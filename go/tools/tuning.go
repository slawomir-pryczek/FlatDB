package tools

import "time"

// Responses smaller than this are copied together with headers and sent with a single write.
// Larger ones are sent using net.Buffers (writev), without copying
const SendCopyLimit = 1024 * 8

// Values smaller than this are copied, so slow client can't block slab mover. Larger ones are
// returned straight from slab memory and stay locked until they're released
const LeaseMinSize = 1024 * 8

// If the client is not reading the response for this long, close the connection.
// Response can be using memory which is locked untill it's send so that's a safety setting
const WriteTimeout = 60 * time.Second
