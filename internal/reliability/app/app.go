package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/catalog"
	"github.com/MycelDB/mycel-lab/internal/reliability/metrics"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase10"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase11"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase12"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase13"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase3"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase4"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase5"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase6"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase7"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase8"
	"github.com/MycelDB/mycel-lab/internal/reliability/phase9"
	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
	"github.com/MycelDB/mycel-lab/internal/reliability/releaseevidence"
	"github.com/MycelDB/mycel-lab/internal/reliability/runner"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	"github.com/MycelDB/mycel-lab/internal/reliability/store"
)

const commandName = "mycel-lab"

var (
	candidateIDPattern = regexp.MustCompile(`^(?:[a-z0-9]|[a-z0-9][a-z0-9-]{0,30}[a-z0-9])$`)
	allocationPattern  = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$`)
)

// Run executes the mycel-lab command and returns a process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		printUsage(stdout)
		return 0
	}

	switch args[0] {
	case "db":
		return runDB(args[1:], stdout, stderr)
	case "import":
		return runImport(args[1:], stdout, stderr)
	case "export":
		return runExport(args[1:], stdout, stderr)
	case "list":
		return runList(args[1:], stdout, stderr)
	case "show":
		return runShow(args[1:], stdout, stderr)
	case "delete":
		return runDelete(args[1:], stdout, stderr)
	case "run":
		return runRun(args[1:], stdout, stderr)
	case "runs":
		return runRuns(args[1:], stdout, stderr)
	case "benchmark":
		return runBenchmark(args[1:], stdout, stderr)
	case "release-bundle":
		return runReleaseBundle(args[1:], stdout, stderr)
	case "release-evidence":
		return runReleaseEvidence(args[1:], stdout, stderr)
	case "phase3":
		return runPhase3(args[1:], stdout, stderr)
	case "phase4":
		return runPhase4(args[1:], stdout, stderr)
	case "phase5":
		return runPhase5(args[1:], stdout, stderr)
	case "phase6":
		return runPhase6(args[1:], stdout, stderr)
	case "phase7":
		return runPhase7(args[1:], stdout, stderr)
	case "phase8":
		return runPhase8(args[1:], stdout, stderr)
	case "phase9":
		return runPhase9(args[1:], stdout, stderr)
	case "phase10":
		return runPhase10(args[1:], stdout, stderr)
	case "phase11":
		return runPhase11(args[1:], stdout, stderr)
	case "phase12":
		return runPhase12(args[1:], stdout, stderr)
	case "phase13":
		return runPhase13(args[1:], stdout, stderr)
	case "version":
		fmt.Fprintln(stdout, "mycel-lab development")
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func runDB(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab db <migrate|status> [flags]")
		return 0
	}
	switch args[0] {
	case "migrate", "status":
		// Valid subcommands; open the database below.
	default:
		fmt.Fprintf(stderr, "unknown db command %q\n", args[0])
		return 2
	}
	ctx := context.Background()
	st, ok := openPostgresFromArgs(ctx, args, stderr)
	if !ok {
		return 2
	}
	defer st.Close()
	switch args[0] {
	case "migrate":
		if err := st.Migrate(ctx); err != nil {
			fmt.Fprintf(stderr, "db migrate: %v\n", err)
			return 1
		}
		fmt.Fprintln(stdout, "database migrations applied")
		return 0
	case "status":
		statuses, err := st.MigrationStatus(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "db status: %v\n", err)
			return 1
		}
		for _, status := range statuses {
			state := "pending"
			if status.Applied {
				state = "applied"
			}
			fmt.Fprintf(stdout, "%s\t%s\t%s\n", status.Version, state, status.Name)
		}
		return 0
	default:
		panic("validated db command reached impossible default")
	}
}

func runImport(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab import [--dry-run] <path>")
		return 0
	}
	path := lastNonFlag(args)
	if path == "" {
		fmt.Fprintln(stderr, "import requires a path")
		return 2
	}
	ctx := context.Background()
	var st store.Store
	if !hasFlag(args, "--dry-run") {
		pg, ok := openPostgresFromArgs(ctx, args, stderr)
		if !ok {
			return 2
		}
		defer pg.Close()
		st = pg
	}
	results, err := catalog.ImportPath(ctx, st, path, catalog.ImportOptions{DryRun: hasFlag(args, "--dry-run"), ProfileDirs: flagValues(args, "--profile-dir")})
	if err != nil {
		fmt.Fprintf(stderr, "import: %v\n", err)
		return 1
	}
	failed := false
	for _, result := range results {
		if result.Error != nil {
			failed = true
			fmt.Fprintf(stderr, "%s\tERROR\t%v\n", result.Path, result.Error)
			continue
		}
		version := ""
		if result.Version > 0 {
			version = fmt.Sprintf("\tv%d", result.Version)
		}
		fmt.Fprintf(stdout, "%s\t%s\t%s\t%s%s\n", result.Action, result.Kind, result.Name, result.Hash, version)
	}
	if failed {
		return 1
	}
	return 0
}

func runExport(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab export <cluster-profile|actor-profile|provider-profile|scenario|suite> <name> [--version <version>]")
		return 0
	}
	if len(nonFlagArgs(args)) < 2 {
		fmt.Fprintln(stderr, "export requires a definition kind and name")
		return 2
	}
	positional := nonFlagArgs(args)
	kind, err := parseDefinitionKind(positional[0])
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	version, err := parseVersion(flagValue(args, "--version"))
	if err != nil {
		fmt.Fprintf(stderr, "invalid --version: %v\n", err)
		return 2
	}
	ctx := context.Background()
	st, ok := openPostgresFromArgs(ctx, args, stderr)
	if !ok {
		return 2
	}
	defer st.Close()
	data, err := catalog.ExportDefinition(ctx, st, kind, positional[1], version)
	if err != nil {
		fmt.Fprintf(stderr, "export: %v\n", err)
		return 1
	}
	fmt.Fprint(stdout, string(data))
	return 0
}

func runList(args []string, stdout, stderr io.Writer) int {
	positional := nonFlagArgs(args)
	if len(positional) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab list <cluster-profile|actor-profile|provider-profile|scenario|suite> [--database-url <url>]")
		return 0
	}
	kind, err := parseDefinitionKind(positional[0])
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	ctx := context.Background()
	st, ok := openPostgresFromArgs(ctx, args, stderr)
	if !ok {
		return 2
	}
	defer st.Close()
	defs, err := st.ListDefinitions(ctx, kind)
	if err != nil {
		fmt.Fprintf(stderr, "list: %v\n", err)
		return 1
	}
	for _, def := range defs {
		fmt.Fprintf(stdout, "%s\tv%d\tused=%d\tcan_edit=%t\t%s\n", def.Name, def.Version, def.UsedByRunCount, def.CanEdit(), def.SpecHash)
	}
	return 0
}

func runShow(args []string, stdout, stderr io.Writer) int {
	if len(nonFlagArgs(args)) < 2 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab show <cluster-profile|actor-profile|provider-profile|scenario|suite> <name> [--version <version>|latest]")
		return 0
	}
	positional := nonFlagArgs(args)
	kind, err := parseDefinitionKind(positional[0])
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	version, err := parseVersion(flagValue(args, "--version"))
	if err != nil {
		fmt.Fprintf(stderr, "invalid --version: %v\n", err)
		return 2
	}
	ctx := context.Background()
	st, ok := openPostgresFromArgs(ctx, args, stderr)
	if !ok {
		return 2
	}
	defer st.Close()
	data, err := catalog.ExportDefinition(ctx, st, kind, positional[1], version)
	if err != nil {
		fmt.Fprintf(stderr, "show: %v\n", err)
		return 1
	}
	fmt.Fprint(stdout, string(data))
	return 0
}

func runDelete(args []string, stdout, stderr io.Writer) int {
	if len(nonFlagArgs(args)) < 2 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab delete <cluster-profile|actor-profile|provider-profile|scenario|suite> <name> [--version <version>]")
		return 0
	}
	positional := nonFlagArgs(args)
	kind, err := parseDefinitionKind(positional[0])
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	version, err := parseVersion(flagValue(args, "--version"))
	if err != nil {
		fmt.Fprintf(stderr, "invalid --version: %v\n", err)
		return 2
	}
	if version == 0 {
		fmt.Fprintln(stderr, "delete requires an explicit --version")
		return 2
	}
	ctx := context.Background()
	st, ok := openPostgresFromArgs(ctx, args, stderr)
	if !ok {
		return 2
	}
	defer st.Close()
	if err := st.DeleteDefinition(ctx, kind, positional[1], version); err != nil {
		fmt.Fprintf(stderr, "delete: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "deleted %s %s v%d\n", kind, positional[1], version)
	return 0
}

func runRun(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab run <scenario|scenario-file|suite|suite-file> <name-or-path> [--dry-run] [--confirm-destructive] [--release-bundle <bundle.yaml> | --image <reference>] [--provider-profile <name-or-path>] [--console-endpoints] [--console-port-base <port>] [--environment-driver <driver>] [--environment-option key=value]")
		return 0
	}
	if len(nonFlagArgs(args)) < 2 {
		fmt.Fprintln(stderr, "run requires a target kind and name/path")
		return 2
	}
	runOpts, ok := runOptionsFromArgs(args, stdout, stderr)
	if !ok {
		return 2
	}
	if runOpts.ReleaseBundle != nil {
		defer runOpts.ReleaseBundle.Close()
	}
	positional := nonFlagArgs(args)
	switch positional[0] {
	case "scenario-file":
		resolved, err := catalog.ResolveScenarioFile(positional[1], resolveOptionsFromRun(args, runOpts))
		if err != nil {
			fmt.Fprintf(stderr, "resolve scenario-file: %v\n", err)
			return 1
		}
		runOpts.ScenarioSourcePath = positional[1]
		result, err := runner.RunScenario(context.Background(), resolved, runOpts)
		if err != nil {
			fmt.Fprintf(stderr, "run scenario-file: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "run %s %s: %s\nartifacts: %s\n", positional[0], positional[1], result.Status, result.ArtifactRoot)
		return 0
	case "suite-file":
		result, err := runner.RunSuiteFile(context.Background(), positional[1], runOpts)
		if err != nil {
			fmt.Fprintf(stderr, "run suite-file: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "suite %s: %d scenario(s)\n", result.SuiteName, len(result.Results))
		for _, scenario := range result.Results {
			fmt.Fprintf(stdout, "- %s: %s artifacts=%s\n", scenario.ScenarioName, scenario.Status, scenario.ArtifactRoot)
		}
		return 0
	case "suite":
		suitePath := positional[1]
		if !looksLikePath(suitePath) {
			suitePath = filepath.Join("tests", "reliability", "suites", suitePath+".yaml")
		}
		result, err := runner.RunSuiteFile(context.Background(), suitePath, runOpts)
		if err != nil {
			fmt.Fprintf(stderr, "run suite: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "suite %s: %d scenario(s)\n", result.SuiteName, len(result.Results))
		for _, scenario := range result.Results {
			fmt.Fprintf(stdout, "- %s: %s artifacts=%s\n", scenario.ScenarioName, scenario.Status, scenario.ArtifactRoot)
		}
		return 0
	case "scenario":
		scenarioPath := positional[1]
		if !looksLikePath(scenarioPath) {
			scenarioPath = filepath.Join("tests", "reliability", "scenarios", scenarioPath, scenarioPath+".yaml")
		}
		resolved, err := catalog.ResolveScenarioFile(scenarioPath, resolveOptionsFromRun(args, runOpts))
		if err != nil {
			fmt.Fprintf(stderr, "resolve scenario: %v\n", err)
			return 1
		}
		runOpts.ScenarioSourcePath = scenarioPath
		result, err := runner.RunScenario(context.Background(), resolved, runOpts)
		if err != nil {
			fmt.Fprintf(stderr, "run scenario: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "run scenario %s: %s\nartifacts: %s\n", positional[1], result.Status, result.ArtifactRoot)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown run target %q\n", positional[0])
		return 2
	}
}

func runPhase3(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase3 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase3.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase3 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 45 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase3.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase3 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase3.Run(ctx, id, phase3.Options{
			WorkspaceRoot: workspaceRoot,
			ArtifactRoot:  strings.TrimSpace(flagValue(args, "--artifact-root")),
			RequireClean:  hasFlag(args, "--require-clean"),
		})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase3 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase3 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase3 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase4(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase4 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase4.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase4 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 45 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase4.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase4 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase4.Run(ctx, id, phase4.Options{
			WorkspaceRoot: workspaceRoot,
			ArtifactRoot:  strings.TrimSpace(flagValue(args, "--artifact-root")),
			RequireClean:  hasFlag(args, "--require-clean"),
		})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase4 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase4 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase4 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase5(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase5 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase5.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase5 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 45 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase5.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase5 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase5.Run(ctx, id, phase5.Options{
			WorkspaceRoot: workspaceRoot,
			ArtifactRoot:  strings.TrimSpace(flagValue(args, "--artifact-root")),
			RequireClean:  hasFlag(args, "--require-clean"),
		})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase5 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase5 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase5 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase6(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase6 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase6.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase6 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 45 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase6.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase6 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase6.Run(ctx, id, phase6.Options{
			WorkspaceRoot: workspaceRoot,
			ArtifactRoot:  strings.TrimSpace(flagValue(args, "--artifact-root")),
			RequireClean:  hasFlag(args, "--require-clean"),
		})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase6 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase6 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase6 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase7(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase7 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase7.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase7 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase7.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase7 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase7.Run(ctx, id, phase7.Options{WorkspaceRoot: workspaceRoot, ArtifactRoot: strings.TrimSpace(flagValue(args, "--artifact-root")), RequireClean: hasFlag(args, "--require-clean")})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase7 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase7 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase7 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase8(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase8 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase8.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase8 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase8.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase8 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase8.Run(ctx, id, phase8.Options{WorkspaceRoot: workspaceRoot, ArtifactRoot: strings.TrimSpace(flagValue(args, "--artifact-root")), RequireClean: hasFlag(args, "--require-clean")})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase8 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase8 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase8 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase9(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase9 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase9.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase9 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase9.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase9 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase9.Run(ctx, id, phase9.Options{WorkspaceRoot: workspaceRoot, ArtifactRoot: strings.TrimSpace(flagValue(args, "--artifact-root")), RequireClean: hasFlag(args, "--require-clean")})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase9 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase9 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase9 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase10(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase10 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase10.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase10 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase10.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase10 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase10.Run(ctx, id, phase10.Options{WorkspaceRoot: workspaceRoot, ArtifactRoot: strings.TrimSpace(flagValue(args, "--artifact-root")), RequireClean: hasFlag(args, "--require-clean")})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase10 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase10 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase10 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase11(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase11 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase11.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase11 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase11.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase11 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase11.Run(ctx, id, phase11.Options{WorkspaceRoot: workspaceRoot, ArtifactRoot: strings.TrimSpace(flagValue(args, "--artifact-root")), RequireClean: hasFlag(args, "--require-clean")})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase11 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase11 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase11 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase12(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase12 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase12.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase12 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase12.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase12 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase12.Run(ctx, id, phase12.Options{WorkspaceRoot: workspaceRoot, ArtifactRoot: strings.TrimSpace(flagValue(args, "--artifact-root")), RequireClean: hasFlag(args, "--require-clean")})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase12 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase12 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase12 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func runPhase13(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab phase13 <list|run <scenario-id>|run-all> [--workspace-root <path>] [--artifact-root <path>] [--timeout <duration>] [--require-clean]")
		return 0
	}
	if args[0] == "list" {
		for _, definition := range phase13.Definitions() {
			fmt.Fprintf(stdout, "%s\t%s\tnon-destructive\n", definition.ID, definition.Name)
		}
		return 0
	}
	if args[0] != "run" && args[0] != "run-all" {
		fmt.Fprintf(stderr, "unknown phase13 command %q\n", args[0])
		return 2
	}
	workspaceRoot := strings.TrimSpace(flagValue(args, "--workspace-root"))
	if workspaceRoot == "" {
		workspaceRoot = "."
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(flagValue(args, "--timeout")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --timeout %q: must be a positive duration\n", raw)
			return 2
		}
		timeout = parsed
	}
	ids := phase13.DefinitionIDs()
	if args[0] == "run" {
		positional := nonFlagArgs(args)
		if len(positional) != 2 {
			fmt.Fprintln(stderr, "phase13 run requires one scenario id")
			return 2
		}
		ids = []string{positional[1]}
	}
	failed := false
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		report, err := phase13.Run(ctx, id, phase13.Options{WorkspaceRoot: workspaceRoot, ArtifactRoot: strings.TrimSpace(flagValue(args, "--artifact-root")), RequireClean: hasFlag(args, "--require-clean")})
		cancel()
		if err != nil {
			failed = true
			if report.ArtifactRoot != "" {
				fmt.Fprintf(stderr, "phase13 scenario %s failed: %v\nartifacts: %s\n", id, err, report.ArtifactRoot)
			} else {
				fmt.Fprintf(stderr, "phase13 scenario %s failed: %v\n", id, err)
			}
			continue
		}
		fmt.Fprintf(stdout, "phase13 scenario %s: %s\nartifacts: %s\n", id, report.Status, report.ArtifactRoot)
	}
	if failed {
		return 1
	}
	return 0
}

func applyCandidateAllocations(bundle *releasebundle.Bundle, candidateID string) error {
	for index := range bundle.Scenarios {
		binding := &bundle.Scenarios[index]
		allocation := candidateID + "-" + binding.Name
		if len(allocation) > 63 || !allocationPattern.MatchString(allocation) {
			return fmt.Errorf("allocation %q is not a valid DNS label", allocation)
		}
		binding.Environment.Namespace = allocation
		if binding.Environment.Options == nil {
			binding.Environment.Options = map[string]any{}
		}
		delete(binding.Environment.Options, "projectNamePrefix")
		delete(binding.Environment.Options, "clusterNamePrefix")
		switch binding.Environment.Driver {
		case "compose":
			binding.Environment.Options["projectNamePrefix"] = allocation
		case "k3d":
			binding.Environment.Options["clusterNamePrefix"] = allocation
		default:
			return fmt.Errorf("scenario %q has unsupported environment driver %q", binding.Name, binding.Environment.Driver)
		}
	}
	return nil
}

func applyReleaseLifecycleOptions(bundle *releasebundle.Bundle, args []string) error {
	phase := strings.TrimSpace(flagValue(args, "--lifecycle-phase"))
	numbering := strings.TrimSpace(flagValue(args, "--candidate-numbering"))
	qualifiedBundle := strings.TrimSpace(flagValue(args, "--qualified-bundle-sha256"))
	approvalID := strings.TrimSpace(flagValue(args, "--approval-id"))
	approvalReason := strings.TrimSpace(flagValue(args, "--approval-reason"))
	approvalScopes := flagValues(args, "--approval-scope")
	for index := range approvalScopes {
		approvalScopes[index] = strings.TrimSpace(approvalScopes[index])
	}
	if phase != "" && numbering == "" {
		if phase == releasebundle.LifecyclePhaseQualification {
			numbering = releasebundle.CandidateNumberingUnnumbered
		} else {
			numbering = releasebundle.CandidateNumberingNumbered
		}
	}
	if phase != "" || numbering != "" || qualifiedBundle != "" {
		if bundle.Lifecycle == nil {
			bundle.Lifecycle = &releasebundle.LifecycleBinding{}
		}
		if phase != "" {
			bundle.Lifecycle.Phase = phase
		}
		if numbering != "" {
			bundle.Lifecycle.CandidateNumbering = numbering
		}
		if qualifiedBundle != "" {
			bundle.Lifecycle.QualifiedBundleSHA256 = qualifiedBundle
		}
	}
	if len(approvalScopes) > 0 || approvalID != "" || approvalReason != "" {
		if bundle.Approval == nil {
			bundle.Approval = &releasebundle.ApprovalBinding{}
		}
		if len(approvalScopes) > 0 {
			bundle.Approval.RequiredScopes = approvalScopes
		}
		bundle.Approval.Consumption = releasebundle.ApprovalConsumptionOneShot
		if approvalID != "" {
			bundle.Approval.ExternalApprovalID = approvalID
		}
		if approvalReason != "" {
			bundle.Approval.Reason = approvalReason
		}
	}
	return nil
}

func runReleaseEvidence(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab release-evidence validate <manifest.json>")
		return 0
	}
	positional := nonFlagArgs(args)
	if args[0] != "validate" || len(positional) != 2 {
		fmt.Fprintln(stderr, "release-evidence requires validate <manifest.json>")
		return 2
	}
	manifest, err := releaseevidence.LoadAndVerify(positional[1])
	if err != nil {
		fmt.Fprintf(stderr, "release-evidence validate: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "release evidence %s is valid for profile %s\n", manifest.Metadata.CandidateID, manifest.Profile.Name)
	return 0
}

func runReleaseBundle(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab release-bundle <build <draft.yaml> <output.yaml> [--daemon-image <ref>] [--candidate-id <id>] [--lifecycle-phase <phase>] [--approval-scope <scope>]|validate <bundle.yaml>>")
		return 0
	}
	if args[0] == "build" {
		positional := nonFlagArgs(args)
		if len(positional) != 3 {
			fmt.Fprintln(stderr, "release-bundle build requires <draft.yaml> <output.yaml>")
			return 2
		}
		bundle, err := releasebundle.LoadDraft(positional[1])
		if err != nil {
			fmt.Fprintf(stderr, "load release bundle draft: %v\n", err)
			return 1
		}
		if image := strings.TrimSpace(flagValue(args, "--daemon-image")); image != "" {
			bundle.Images.Daemon.Reference = image
		}
		if bundle.Images.Daemon.Reference == "" {
			fmt.Fprintln(stderr, "release-bundle build requires --daemon-image")
			return 2
		}
		candidateID := strings.TrimSpace(flagValue(args, "--candidate-id"))
		if !candidateIDPattern.MatchString(candidateID) {
			fmt.Fprintln(stderr, "release-bundle build requires a lowercase DNS-label --candidate-id of at most 32 characters")
			return 2
		}
		bundle.Metadata.Name = "release-execution-" + candidateID
		bundle.Metadata.CandidateID = candidateID
		bundle.Metadata.CreatedAt = time.Now().UTC().Format(time.RFC3339)
		if err := applyReleaseLifecycleOptions(bundle, args); err != nil {
			fmt.Fprintf(stderr, "release-bundle build: %v\n", err)
			return 2
		}
		if err := applyCandidateAllocations(bundle, candidateID); err != nil {
			fmt.Fprintf(stderr, "release-bundle build: %v\n", err)
			return 2
		}
		ctx, cancel := context.WithTimeout(context.Background(), releasebundle.MaximumOuterBound)
		defer cancel()
		if err := bundle.Capture(ctx, nil, nil); err != nil {
			fmt.Fprintf(stderr, "capture release bundle: %v\n", err)
			return 1
		}
		for index := range bundle.Scenarios {
			binding := &bundle.Scenarios[index]
			sourceRoot, ok := bundle.ResolvedSource(binding.Source)
			if !ok {
				fmt.Fprintf(stderr, "capture release bundle: scenario %s has unknown source\n", binding.Name)
				return 1
			}
			scenarioPath := filepath.Join(sourceRoot, binding.ScenarioPath)
			resolved, resolveErr := catalog.ResolveScenarioFile(scenarioPath, catalog.ResolveOptions{ProviderDryRun: true, DeferLiveProviderValidation: true})
			if resolveErr != nil {
				fmt.Fprintf(stderr, "resolve bundled scenario %s: %v\n", binding.Name, resolveErr)
				return 1
			}
			binding.ResolvedScenarioSHA256, err = runner.ResolvedScenarioSHA256(resolved)
			if err != nil {
				fmt.Fprintf(stderr, "hash bundled scenario %s: %v\n", binding.Name, err)
				return 1
			}
			if len(binding.RequiredTools) == 0 {
				binding.RequiredTools = []string{"git", "docker", "docker-buildx", "docker-compose"}
				if binding.Environment.Driver == "k3d" {
					binding.RequiredTools = append(binding.RequiredTools, "k3d", "kubectl")
				}
			}
		}
		if err := bundle.ValidateStructure(); err != nil {
			fmt.Fprintf(stderr, "validate captured release bundle: %v\n", err)
			return 1
		}
		if err := bundle.Write(positional[2]); err != nil {
			fmt.Fprintf(stderr, "write release bundle: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "wrote release execution bundle %s\n", positional[2])
		return 0
	}
	if args[0] != "validate" || len(nonFlagArgs(args)) != 2 {
		fmt.Fprintln(stderr, "release-bundle requires build or validate")
		return 2
	}
	path := nonFlagArgs(args)[1]
	bundle, err := releasebundle.Load(path)
	if err != nil {
		fmt.Fprintf(stderr, "load release bundle: %v\n", err)
		return 1
	}
	defer bundle.Close()
	ctx, cancel := context.WithTimeout(context.Background(), bundle.MaximumOuterTimeout())
	defer cancel()
	record, err := bundle.Preflight(ctx, releasebundle.CurrentHarnessIdentityContext(ctx, bundle), nil, nil)
	encoded, encodeErr := json.MarshalIndent(record, "", "  ")
	if encodeErr != nil {
		fmt.Fprintf(stderr, "encode release bundle validation: %v\n", encodeErr)
		return 1
	}
	fmt.Fprintln(stdout, string(encoded))
	if err != nil {
		fmt.Fprintf(stderr, "validate release bundle: %v\n", err)
		return 1
	}
	return 0
}

func runOptionsFromArgs(args []string, stdout, stderr io.Writer) (runner.Options, bool) {
	consolePortBase := 0
	if raw := flagValue(args, "--console-port-base"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			fmt.Fprintf(stderr, "invalid --console-port-base %q: must be a positive integer\n", raw)
			return runner.Options{}, false
		}
		consolePortBase = parsed
	}
	environmentOverride, err := environmentOverrideFromArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "invalid environment override: %v\n", err)
		return runner.Options{}, false
	}
	imageOverride, err := imageOverrideFromArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --image: %v\n", err)
		return runner.Options{}, false
	}
	var bundle *releasebundle.Bundle
	bundlePath := strings.TrimSpace(flagValue(args, "--release-bundle"))
	if environmentOverride != nil && environmentOverride.Driver == spec.ProcessEnvironmentDriver {
		if hasFlag(args, "--release-bundle") {
			fmt.Fprintln(stderr, "process is not supported for release bundles")
			return runner.Options{}, false
		}
		if imageOverride != "" {
			fmt.Fprintln(stderr, "process does not support --image; use a local binary")
			return runner.Options{}, false
		}
	}
	if hasFlag(args, "--release-bundle") && (bundlePath == "" || strings.HasPrefix(bundlePath, "-")) {
		fmt.Fprintln(stderr, "invalid --release-bundle: requires a nonempty path that does not begin with '-'")
		return runner.Options{}, false
	}
	if bundlePath != "" {
		bundle, err = releasebundle.Load(bundlePath)
		if err != nil {
			fmt.Fprintf(stderr, "invalid --release-bundle: %v\n", err)
			return runner.Options{}, false
		}
	}
	return runner.Options{
		DryRun:                   hasFlag(args, "--dry-run"),
		ArtifactRoot:             flagValue(args, "--artifact-root"),
		ConfirmDestructive:       hasFlag(args, "--confirm-destructive"),
		KeepEnvironmentOnFailure: hasFlag(args, "--keep-environment-on-failure"),
		ConsoleEndpoints:         hasFlag(args, "--console-endpoints") || hasFlag(args, "--expose-console-ports"),
		ConsolePortBase:          consolePortBase,
		EnvironmentOverride:      environmentOverride,
		ImageOverride:            imageOverride,
		ProviderProfileOverride:  strings.TrimSpace(flagValue(args, "--provider-profile")),
		ProfileDirs:              flagValues(args, "--profile-dir"),
		ProgressWriter:           stdout,
		ReleaseBundle:            bundle,
	}, true
}

func resolveOptionsFromRun(args []string, opts runner.Options) catalog.ResolveOptions {
	return catalog.ResolveOptions{
		ProfileDirs:                 flagValues(args, "--profile-dir"),
		ProviderProfileOverride:     opts.ProviderProfileOverride,
		ProviderDryRun:              opts.DryRun,
		DeferLiveProviderValidation: true,
		ProviderManifest:            opts.ProviderManifest,
	}
}

func imageOverrideFromArgs(args []string) (string, error) {
	var value string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		imageArg := false
		switch {
		case arg == "--image":
			imageArg = true
			if i+1 >= len(args) {
				return "", fmt.Errorf("requires a nonempty image reference")
			}
			value = strings.TrimSpace(args[i+1])
			i++
		case strings.HasPrefix(arg, "--image="):
			imageArg = true
			value = strings.TrimSpace(strings.TrimPrefix(arg, "--image="))
		}
		if imageArg && (value == "" || strings.HasPrefix(value, "-")) {
			return "", fmt.Errorf("requires a nonempty image reference that does not begin with '-'")
		}
	}
	return value, nil
}

func environmentOverrideFromArgs(args []string) (*spec.EnvironmentSpec, error) {
	override := spec.EnvironmentSpec{}
	if driver := flagValue(args, "--environment-driver"); driver != "" {
		override.Driver = driver
	}
	if namespace := flagValue(args, "--environment-namespace"); namespace != "" {
		override.Namespace = namespace
	}
	for _, raw := range flagValues(args, "--environment-option") {
		key, value, ok := strings.Cut(raw, "=")
		if !ok || strings.TrimSpace(key) == "" {
			return nil, fmt.Errorf("--environment-option must be key=value, got %q", raw)
		}
		if override.Options == nil {
			override.Options = map[string]any{}
		}
		override.Options[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	if override.Driver == "" && override.Namespace == "" && len(override.Options) == 0 {
		return nil, nil
	}
	return &override, nil
}

func runRuns(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || isHelp(args[0]) {
		fmt.Fprintln(stdout, "Usage: mycel-lab runs <list|show|compare> [arguments]")
		return 0
	}
	ctx := context.Background()
	st, ok := openPostgresFromArgs(ctx, args, stderr)
	if !ok {
		return 2
	}
	defer st.Close()
	switch args[0] {
	case "list":
		runs, err := st.ListRuns(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "runs list: %v\n", err)
			return 1
		}
		for _, run := range runs {
			finished := ""
			if run.FinishedAt != nil {
				finished = run.FinishedAt.Format("2006-01-02T15:04:05Z07:00")
			}
			fmt.Fprintf(stdout, "%s\t%s\tv%d\t%s\tstarted=%s\tfinished=%s\n", run.ID, run.ScenarioName, run.ScenarioVersion, run.Status, run.StartedAt.Format("2006-01-02T15:04:05Z07:00"), finished)
		}
		return 0
	case "show":
		positional := nonFlagArgs(args)
		if len(positional) < 2 {
			fmt.Fprintln(stderr, "runs show requires a run id")
			return 2
		}
		details, err := st.GetRun(ctx, positional[1])
		if err != nil {
			fmt.Fprintf(stderr, "runs show: %v\n", err)
			return 1
		}
		summary := metrics.FromRunDetails(details)
		fmt.Fprintf(stdout, "run: %s\nscenario: %s v%d\nstatus: %s\nstarted: %s\n", details.Run.ID, details.Run.ScenarioName, details.Run.ScenarioVersion, details.Run.Status, details.Run.StartedAt.Format("2006-01-02T15:04:05Z07:00"))
		if details.Run.FinishedAt != nil {
			fmt.Fprintf(stdout, "finished: %s\n", details.Run.FinishedAt.Format("2006-01-02T15:04:05Z07:00"))
		}
		fmt.Fprintf(stdout, "events: %d\nmetrics: %d\nartifacts: %d\ncommits/sec: %.3f\ntransient errors: %d\npermanent errors: %d\n", len(details.Events), len(details.Metrics), len(details.Artifacts), summary.CommitsPerSecond, summary.TransientErrors, summary.PermanentErrors)
		for _, artifact := range details.Artifacts {
			fmt.Fprintf(stdout, "artifact: %s\t%s\n", artifact.Type, artifact.Path)
		}
		return 0
	case "compare":
		positional := nonFlagArgs(args)
		if len(positional) < 3 {
			fmt.Fprintln(stderr, "runs compare requires two run ids")
			return 2
		}
		left, err := st.GetRun(ctx, positional[1])
		if err != nil {
			fmt.Fprintf(stderr, "runs compare: %v\n", err)
			return 1
		}
		right, err := st.GetRun(ctx, positional[2])
		if err != nil {
			fmt.Fprintf(stderr, "runs compare: %v\n", err)
			return 1
		}
		cmp := metrics.Compare(metrics.FromRunDetails(left), metrics.FromRunDetails(right))
		fmt.Fprintf(stdout, "compare: %s -> %s\ncommits/sec delta: %.3f\ntransient error delta: %d\npermanent error delta: %d\n", positional[1], positional[2], cmp.Delta.CommitsPerSecond, cmp.Delta.TransientErrors, cmp.Delta.PermanentErrors)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown runs command %q\n", args[0])
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintf(w, `%s designs, runs, observes, and compares long-running MycelDB cluster experiments.

Usage:
  mycel-lab <command> [arguments]

Commands:
  db       Manage the reliability database schema
  import   Import YAML definitions into the reliability catalog
  export   Export catalog definitions as YAML
  list     List catalog definitions
  show     Show one catalog definition as YAML
  delete   Delete one unused catalog definition version
  run      Run scenarios or suites
  runs     List, show, and compare persisted runs
  benchmark  Compare report-only benchmark repetitions
  release-bundle  Validate a hermetic release execution bundle
  release-evidence  Validate a Phase 13 coordinated release evidence manifest
  phase3   Run non-destructive semantic-refactoring Phase 3 contract scenarios
  phase4   Run non-destructive authoritative embedding-set Phase 4 scenarios
  phase5   Run non-destructive exact-retrieval and unified-index Phase 5 scenarios
  phase6   Run non-destructive HNSW and approximate-retrieval Phase 6 scenarios
  phase7   Run non-destructive native-lexical target Phase 7 scenarios
  phase8   Run non-destructive lexical-serving Phase 8 scenarios
  phase9   Run non-destructive shared-retrieval Phase 9 scenarios
  phase10  Run non-destructive Search Profile Phase 10 scenarios
  phase11  Run non-destructive managed-generation and retrieval-storage Phase 11 scenarios
  phase12  Run non-destructive obsolete-surface-removal Phase 12 scenarios
  phase13  Run non-destructive hardening and release-evidence Phase 13 scenarios
  version  Print version information

Use "mycel-lab <command> --help" for command-specific help.
`, commandName)
}

func isHelp(arg string) bool {
	return arg == "help" || arg == "--help" || arg == "-h"
}

func nonFlagArgs(args []string) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if strings.HasPrefix(arg, "--") {
			if flagTakesValue(arg) && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
			}
			continue
		}
		if strings.HasPrefix(arg, "-") {
			continue
		}
		out = append(out, arg)
	}
	return out
}

func flagTakesValue(arg string) bool {
	if strings.Contains(arg, "=") {
		return false
	}
	switch arg {
	case "--database-url", "--artifact-root", "--profile-dir", "--output", "--version", "--console-port-base", "--image", "--provider-profile", "--release-bundle", "--environment-driver", "--environment-namespace", "--environment-option", "--daemon-image", "--candidate-id", "--lifecycle-phase", "--candidate-numbering", "--qualified-bundle-sha256", "--approval-scope", "--approval-id", "--approval-reason", "--workspace-root", "--timeout":
		return true
	default:
		return false
	}
}

func hasFlag(args []string, name string) bool {
	for _, arg := range args {
		if arg == name || strings.HasPrefix(arg, name+"=") {
			return true
		}
	}
	return false
}

func looksLikePath(value string) bool {
	return strings.HasSuffix(value, ".yaml") || strings.HasSuffix(value, ".yml") || strings.Contains(value, string(os.PathSeparator))
}

func openPostgresFromArgs(ctx context.Context, args []string, stderr io.Writer) (*store.PostgresStore, bool) {
	databaseURL := flagValue(args, "--database-url")
	if databaseURL == "" {
		databaseURL = os.Getenv("MYCEL_LAB_DATABASE_URL")
	}
	if databaseURL == "" {
		databaseURL = os.Getenv("MYCEL_RELIABILITY_DATABASE_URL")
	}
	if databaseURL == "" {
		databaseURL = os.Getenv("DATABASE_URL")
	}
	if databaseURL == "" {
		fmt.Fprintln(stderr, "database URL is required via --database-url, MYCEL_LAB_DATABASE_URL, MYCEL_RELIABILITY_DATABASE_URL, or DATABASE_URL")
		return nil, false
	}
	st, err := store.OpenPostgres(ctx, databaseURL)
	if err != nil {
		fmt.Fprintf(stderr, "open database: %v\n", err)
		return nil, false
	}
	return st, true
}

func parseDefinitionKind(value string) (store.DefinitionKind, error) {
	switch value {
	case "cluster-profile", "cluster", "clusters":
		return store.KindClusterProfile, nil
	case "actor-profile", "actor", "actors":
		return store.KindActorProfile, nil
	case "provider-profile", "provider", "providers":
		return store.KindProviderProfile, nil
	case "scenario", "scenarios":
		return store.KindScenario, nil
	case "suite", "suites":
		return store.KindSuite, nil
	default:
		return "", fmt.Errorf("unsupported definition kind %q", value)
	}
}

func parseVersion(value string) (int, error) {
	if value == "" || value == "latest" {
		return 0, nil
	}
	version, err := strconv.Atoi(value)
	if err != nil || version <= 0 {
		return 0, fmt.Errorf("must be a positive integer or latest")
	}
	return version, nil
}

func flagValue(args []string, name string) string {
	values := flagValues(args, name)
	if len(values) == 0 {
		return ""
	}
	return values[len(values)-1]
}

func flagValues(args []string, name string) []string {
	var values []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == name && i+1 < len(args) {
			values = append(values, args[i+1])
			i++
			continue
		}
		if strings.HasPrefix(arg, name+"=") {
			values = append(values, strings.TrimPrefix(arg, name+"="))
		}
	}
	return values
}

func lastNonFlag(args []string) string {
	positional := nonFlagArgs(args)
	if len(positional) == 0 {
		return ""
	}
	return positional[len(positional)-1]
}
