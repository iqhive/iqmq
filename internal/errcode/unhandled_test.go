package errcode_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/iqhive/iqmq/internal/errcode"
)

// TestUnhandledMarksAnErrorAndChangesNothingElse: the mark is found through what
// a middleware wraps around it, and the error beneath it keeps its text, its code
// and its identity.
func TestUnhandledMarksAnErrorAndChangesNothingElse(t *testing.T) {
	cause := errcode.New(errcode.CorruptMessage, "the body does not decode")
	marked := errcode.Unhandled(cause)
	for name, err := range map[string]error{
		"marked":            marked,
		"wrapped":           fmt.Errorf("handling: %w", marked),
		"joined with other": errors.Join(errors.New("other"), marked),
	} {
		if !errcode.IsUnhandled(err) {
			t.Errorf("%s: the mark is not found", name)
		}
		if !errors.Is(err, cause) {
			t.Errorf("%s: errors.Is does not find the cause", name)
		}
	}
	if marked.Error() != cause.Error() {
		t.Errorf("the text is %q, want %q", marked.Error(), cause.Error())
	}
	if got := errcode.CodeOf(marked); got != errcode.CorruptMessage {
		t.Errorf("the code is %v, want CorruptMessage", got)
	}
	if got := errcode.Unmarked(marked); got != cause { //nolint:errorlint // the very error is wanted back
		t.Errorf("without its mark the error is %v, want the one that was marked", got)
	}
	wrapped := fmt.Errorf("handling: %w", marked)
	if got := errcode.Unmarked(wrapped); got != wrapped { //nolint:errorlint // as above
		t.Errorf("an error around a marked one became %v", got)
	}
	for name, err := range map[string]error{"nil": nil, "not marked": cause} {
		if errcode.IsUnhandled(err) {
			t.Errorf("%s: reported as marked", name)
		}
	}
}
