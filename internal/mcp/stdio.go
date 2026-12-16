package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
)

const maxStdioLineBytes = 16 << 20

var errLineTooLong = errors.New("stdio JSON-RPC message exceeds maximum line length")

type syncLineWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (sw *syncLineWriter) writeJSONLine(v any) error {
	encoded, err := json.Marshal(v)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')

	sw.mu.Lock()
	defer sw.mu.Unlock()
	_, err = sw.w.Write(encoded)
	return err
}

type readLineResult struct {
	line []byte
	err  error
}

func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	if r == nil || w == nil {
		return errors.New("stdio reader and writer must not be nil")
	}

	reqCtx, cancelRequests := context.WithCancel(ctx)
	defer cancelRequests()

	writer := &syncLineWriter{w: w}
	linesCh := make(chan readLineResult, 1)
	stopReader := make(chan struct{})
	defer close(stopReader)

	go func() {
		br := bufio.NewReaderSize(r, 64*1024)
		for {
			line, err := readLineLimited(br, maxStdioLineBytes)
			if len(line) > 0 {
				select {
				case linesCh <- readLineResult{line: line}:
				case <-stopReader:
					return
				}
			}
			if err != nil {
				select {
				case linesCh <- readLineResult{err: err}:
				case <-stopReader:
				}
				return
			}
		}
	}()

	emitProgress := func(params ProgressParams) {
		_ = writer.writeJSONLine(RPCNotification{
			JSONRPC: JSONRPCVersion,
			Method:  "notifications/progress",
			Params:  params,
		})
	}

	var wg sync.WaitGroup
	var asyncWriteErr error
	var asyncErrOnce sync.Once
	recordWriteErr := func(err error) {
		asyncErrOnce.Do(func() {
			asyncWriteErr = fmt.Errorf("write response: %w", err)
			cancelRequests()
		})
	}

	for {
		select {
		case <-reqCtx.Done():
			cancelRequests()
			wg.Wait()
			if asyncWriteErr != nil {
				return asyncWriteErr
			}
			return ctx.Err()
		case item := <-linesCh:
			if item.err != nil {
				if errors.Is(item.err, io.EOF) {
					wg.Wait()
					return asyncWriteErr
				}
				if errors.Is(item.err, errLineTooLong) {
					_ = writer.writeJSONLine(newErrorResponse(nil, CodeInvalidRequest, item.err.Error()))
					continue
				}
				cancelRequests()
				wg.Wait()
				return item.err
			}

			trimmed := bytes.TrimSpace(item.line)
			if len(trimmed) == 0 {
				continue
			}

			env, parseErrResp := parseEnvelope(trimmed)
			if parseErrResp != nil {
				if werr := writer.writeJSONLine(parseErrResp); werr != nil {
					cancelRequests()
					wg.Wait()
					return fmt.Errorf("write error response: %w", werr)
				}
				continue
			}

			if isStreamingToolCall(env) {
				wg.Add(1)
				go func(callEnv rpcEnvelope) {
					defer wg.Done()
					resp := s.dispatch(reqCtx, callEnv, emitProgress)
					if resp != nil {
						if werr := writer.writeJSONLine(resp); werr != nil {
							recordWriteErr(werr)
						}
					}
				}(env)
				continue
			}

			resp := s.dispatch(reqCtx, env, emitProgress)
			if resp != nil {
				if werr := writer.writeJSONLine(resp); werr != nil {
					cancelRequests()
					wg.Wait()
					return fmt.Errorf("write response: %w", werr)
				}
			}
		}
	}
}

func readLineLimited(br *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	for {
		frag, isPrefix, err := br.ReadLine()
		if len(frag) > 0 {
			if len(buf)+len(frag) > maxBytes {
				for isPrefix && err == nil {
					_, isPrefix, err = br.ReadLine()
				}
				return nil, errLineTooLong
			}
			buf = append(buf, frag...)
		}
		if err != nil {
			return buf, err
		}
		if !isPrefix {
			return buf, nil
		}
	}
}
