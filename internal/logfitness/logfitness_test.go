// Package logfitness holds the source-level check that no log line records an
// error's raw text.
package logfitness

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// redactors are the calls whose result is safe to log.
var redactors = []string{
	"errdesc.", "decodeerr.Describe(", "sanitizeErr(", "describeErr(", "errText(", "panicText(",
	// A fixed sentinel, and a cause already described by decodeerr.
	"ErrNotCloudEvent.Error()", "sanitizeLog(cause)",
}

func TestLogCallsNeverRecordRawErrorText(t *testing.T) {
	fset := token.NewFileSet()
	for _, root := range []string{"../../cmd", "../../internal"} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(n ast.Node) bool {
				checkCall(t, fset, n)
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// checkCall reports a call that pairs an error key with an unredacted value.
func checkCall(t *testing.T, fset *token.FileSet, n ast.Node) {
	call, ok := n.(*ast.CallExpr)
	if !ok {
		return
	}
	for i := 0; i+1 < len(call.Args); i++ {
		if !isErrorKey(call.Args[i]) {
			continue
		}
		var src bytes.Buffer
		if err := printer.Fprint(&src, fset, call.Args[i+1]); err != nil {
			t.Fatal(err)
		}
		if !redacted(src.String()) {
			t.Errorf("%s: logs %s without redaction", fset.Position(call.Pos()), src.String())
		}
	}
}

func isErrorKey(e ast.Expr) bool {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return false
	}
	switch key, _ := strconv.Unquote(lit.Value); key {
	case "error", "err", "cause", "panic":
		return true
	}
	return false
}

func redacted(src string) bool {
	for _, r := range redactors {
		if strings.Contains(src, r) {
			return true
		}
	}
	return false
}
