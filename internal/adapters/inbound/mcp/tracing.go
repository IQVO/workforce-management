package mcp

import (
	"context"
	"errors"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var toolNames sync.Map

var errToolFailed = errors.New("tool call failed")

// traceToolCalls opens one span per tools/call, including the calls the SDK
// refuses before a handler runs. The error text is never recorded: it quotes
// the arguments, which name associates.
func traceToolCalls(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != "tools/call" {
			return next(ctx, method, req)
		}
		name := "unknown"
		if p, ok := req.GetParams().(*mcp.CallToolParamsRaw); ok {
			if _, known := toolNames.Load(p.Name); known {
				name = p.Name
			}
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name,
			trace.WithAttributes(attribute.String("mcp.tool.name", name)))
		defer span.End()

		res, err := next(ctx, method, req)
		result, ok := res.(*mcp.CallToolResult)
		if err != nil || (ok && result != nil && result.IsError) {
			span.RecordError(errToolFailed)
			span.SetStatus(codes.Error, errToolFailed.Error())
		}
		return res, err
	}
}
