package simrun

import (
	"fmt"
	"strings"
)

var diag740 []string

func Diagnostic740(format string, args ...any) {
	Aside(func() { diag740 = append(diag740, fmt.Sprintf(format, args...)) })
}
func Diagnostic740Text() (text string) { Aside(func() { text = strings.Join(diag740, "") }); return }
