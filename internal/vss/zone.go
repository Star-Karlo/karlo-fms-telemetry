package vss

import "time"

// deviceZone is the fleet's timezone (WIB, UTC+7): the cameras report
// device-local wall time with no zone. A FixedZone so the result does not
// depend on tzdata being in the container image.
var deviceZone = time.FixedZone("WIB", 7*3600)
