package retry

import "errors"

// PermanentError marks an error as non-retryable: retrying cannot help (bad
// input, a 400, a missing resource). The task goes straight to FAILED no
// matter how many attempts remain.
//
// Errors are retryable by default. Task code opts out with Permanent.
type PermanentError struct {
	Err error
}

// Permanent wraps err so IsPermanent reports true for it and for any error
// that wraps it (fmt.Errorf("...: %w", ...)). Permanent(nil) returns nil, so
// `return Permanent(err)` is safe on a success path too.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Err: err}
}

func (e *PermanentError) Error() string { return "permanent: " + e.Err.Error() }

// Unwrap lets errors.Is and errors.As see the original error.
func (e *PermanentError) Unwrap() error { return e.Err }

// IsPermanent reports whether err, or anything in its wrap chain, was marked
// with Permanent.
func IsPermanent(err error) bool {
	var pe *PermanentError
	return errors.As(err, &pe)
}
