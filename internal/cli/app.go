// Package cli provides the common Couch command entry points.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/go-faster/sdk/app"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.uber.org/zap"

	"github.com/go-faster/couch/internal/telemetry"
)

// RunService runs a long-lived command with the Couch SDK configuration.
func RunService(name string, run func(context.Context) error) {
	// The SDK defaults to OTLP. Start network exporters only when configured.
	for _, signal := range []string{"METRICS", "TRACES", "LOGS"} {
		name := "OTEL_" + signal + "_EXPORTER"
		if os.Getenv(name) == "" && os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" &&
			os.Getenv("OTEL_EXPORTER_OTLP_"+signal+"_ENDPOINT") == "" {
			if err := os.Setenv(name, "none"); err != nil {
				panic(err)
			}
		}
	}
	app.Run(func(ctx context.Context, _ *zap.Logger, sdk *app.Telemetry) error {
		ctx, err := telemetry.With(ctx, sdk.MeterProvider(), sdk.TracerProvider())
		if err != nil {
			return err
		}
		err = run(ctx)
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		if err != nil && !errors.Is(err, ctx.Err()) {
			// Keep detailed CLI diagnostics local to stderr.
			_, _ = fmt.Fprintln(os.Stderr, err)
			return errors.New("service failed")
		}
		return err
	},
		app.WithModulePath("github.com/go-faster/couch"),
		// Avoid process.command_args, which can contain image and agent names.
		app.WithResourceOptions(resource.WithTelemetrySDK(), resource.WithProcessRuntimeName()),
		app.WithServiceName(name),
	)
}
