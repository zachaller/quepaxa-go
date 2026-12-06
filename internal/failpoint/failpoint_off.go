//go:build !failpoints

package failpoint

// Enabled reports whether this binary was built with failpoints.
const Enabled = false

// Inject is a no-op without the failpoints build tag.
func Inject(name string) {}

// Enable is unavailable without the failpoints build tag.
func Enable(name, spec string) error { return errDisabled }

// Disable is a no-op without the failpoints build tag.
func Disable(name string) {}

// List returns nothing without the failpoints build tag.
func List() map[string]string { return nil }
