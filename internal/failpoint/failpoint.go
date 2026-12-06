package failpoint

import "errors"

var errDisabled = errors.New("failpoint: binary built without the failpoints tag")
