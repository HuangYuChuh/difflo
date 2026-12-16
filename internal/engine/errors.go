package engine

import "errors"

var (
	ErrJobNotFound        = errors.New("engine: job not found")
	ErrJobAlreadyTerminal = errors.New("engine: job already in terminal phase")
	ErrInvalidJobSpec     = errors.New("engine: invalid job spec")
	ErrEngineClosed       = errors.New("engine: engine is closed")
	ErrLedgerRequired     = errors.New("engine: ledger is required")
)
