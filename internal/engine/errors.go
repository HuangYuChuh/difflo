package engine

import "errors"

var (
	ErrJobNotFound        = errors.New("engine: job not found")
	ErrJobAlreadyTerminal = errors.New("engine: job already in terminal phase")
	ErrInvalidJobSpec     = errors.New("engine: invalid job spec")
	ErrInvalidJobID       = errors.New("engine: job id must not be empty")
	ErrInvalidJobStoreDSN = errors.New("engine: invalid sqlite job store path or DSN")
	ErrJobStoreClosed     = errors.New("engine: job store is closed")
	ErrEngineClosed       = errors.New("engine: engine is closed")
	ErrLedgerRequired     = errors.New("engine: ledger is required")
)
