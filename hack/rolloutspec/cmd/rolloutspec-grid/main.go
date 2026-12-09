// Command rolloutspec-grid renders one rollout state machine for review:
// the expanded (state x event x window) grid as JSON, the transitions as a
// Mermaid state diagram, or a narrative markdown document.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"sigs.k8s.io/ome/tests/rolloutspec"
)

// historyFlag collects a repeatable --history flag into an ordered list of
// sidecar file paths.
type historyFlag []string

func (h *historyFlag) String() string { return strings.Join(*h, ",") }

func (h *historyFlag) Set(v string) error {
	*h = append(*h, v)
	return nil
}

// renderer writes one machine in one output format. Only a renderer that
// reads the history sidecars accepts --history; the others refuse the flag
// rather than drop the sidecars silently.
type renderer struct {
	render       func(w io.Writer, m *rolloutspec.Machine, historyPaths []string) error
	readsHistory bool
}

// withoutHistory adapts a renderer that takes no sidecars.
func withoutHistory(render func(w io.Writer, m *rolloutspec.Machine) error) renderer {
	return renderer{render: func(w io.Writer, m *rolloutspec.Machine, _ []string) error {
		return render(w, m)
	}}
}

// renderers maps every accepted --format value to its renderer. The flag's
// usage and the refusals list its keys, so a new format is one row here.
var renderers = map[string]renderer{
	"json":     {render: emitJSONWithHistory, readsHistory: true},
	"markdown": withoutHistory(emitMarkdown),
	"mermaid":  withoutHistory(emitMermaid),
}

func anyFormat(renderer) bool      { return true }
func readsHistory(r renderer) bool { return r.readsHistory }

// formats lists, in name order, the --format values whose renderer keep
// accepts.
func formats(keep func(renderer) bool) []string {
	var names []string
	for name, r := range renderers {
		if keep(r) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// oneOf joins names as "a, b, or c" for a usage line or a refusal.
func oneOf(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + ", or " + names[len(names)-1]
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "rolloutspec-grid:", err)
		os.Exit(1)
	}
}

// run parses flags, renders the requested machine into memory, and only
// then opens --out: a failed load or render must never leave a truncated or
// empty file behind.
func run(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("rolloutspec-grid", flag.ContinueOnError)
	machine := fs.String("machine", "", "machine name to render (required)")
	format := fs.String("format", "json", "output format: "+oneOf(formats(anyFormat)))
	out := fs.String("out", "", "output path (default stdout)")
	var history historyFlag
	fs.Var(&history, "history", "path to a history sidecar YAML (repeatable)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *machine == "" {
		return fmt.Errorf("--machine is required")
	}
	r, ok := renderers[*format]
	if !ok {
		return fmt.Errorf("unknown --format %q (want %s)", *format, oneOf(formats(anyFormat)))
	}
	if len(history) > 0 && !r.readsHistory {
		return fmt.Errorf("--history is read by --format %s only, not %q", oneOf(formats(readsHistory)), *format)
	}

	m, err := rolloutspec.Load(*machine)
	if err != nil {
		return fmt.Errorf("load machine %q: %w", *machine, err)
	}

	var buf bytes.Buffer
	if err := r.render(&buf, m, history); err != nil {
		return err
	}

	if *out == "" {
		_, err := stdout.Write(buf.Bytes())
		return err
	}
	f, err := os.Create(*out)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
