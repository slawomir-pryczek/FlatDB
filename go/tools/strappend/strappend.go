package strappend

import "strconv"

// append helper, so we can build response without fmt
type StrAppend []byte

func (h StrAppend) S(s string) StrAppend { return append(h, s...) }
func (h StrAppend) B(b []byte) StrAppend { return append(h, b...) }
func (h StrAppend) I(i int) StrAppend    { return strconv.AppendInt(h, int64(i), 10) }
