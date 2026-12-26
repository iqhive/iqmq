package errcode

import "errors"

// unhandled is the mark Unhandled puts on an error.
type unhandled struct{ err error }

// Error is the text of the error it marks.
func (u *unhandled) Error() string { return u.err.Error() }

// Unwrap gives errors.Is, errors.As and the walks over codes and directives the
// error it marks.
func (u *unhandled) Unwrap() error { return u.err }

// Unhandled marks err, which is not nil, as the failure of a delivery that never
// reached the application's handler, for code of this module that stands in that
// handler's place (typed.NewHandler). The runner leaves what a handler fails under
// SettlementManual to the handler, and nobody would settle such a delivery.
func Unhandled(err error) error { return &unhandled{err: err} }

// Unmarked returns the error that Unhandled marked when err is that mark, and err
// itself otherwise. The runner reads the mark and then goes on with the error that
// the application knows.
func Unmarked(err error) error {
	if u, ok := err.(*unhandled); ok { //nolint:errorlint // a mark further down stays where it is
		return u.err
	}
	return err
}

// IsUnhandled reports whether err carries the mark of Unhandled.
func IsUnhandled(err error) bool {
	var u *unhandled
	return errors.As(err, &u)
}
