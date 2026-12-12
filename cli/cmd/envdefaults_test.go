package cmd

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/spf13/cobra"
)

func newRunLikeCmd() *cobra.Command {
	c := &cobra.Command{Use: "run"}
	c.Flags().String("endpoint", "", "")
	c.Flags().StringSlice("endpoints", []string{}, "")
	c.Flags().String("access-key", "", "")
	c.Flags().String("secret-key", "", "")
	c.Flags().String("bucket", "", "")
	c.Flags().Int("threads", 1, "")
	c.Flags().String("test-hosts", "127.0.0.1", "")
	c.Flags().Bool(flagSkipImagePull, false, "")
	// RDMA flags
	c.Flags().Bool("use-rdma", false, "")
	c.Flags().String("rdma-local-ip", "", "")
	c.Flags().String("rdma-threshold", "1MB", "")
	c.Flags().Bool("rdma-fallback", false, "")
	c.Flags().String("rdma-device", "auto", "")
	c.Flags().String("rdma-log-level", "WARN", "")
	c.Flags().Int64("rdma-timeout-ms", 30000, "")
	c.Flags().Bool("rdma-allow-missing-bytes-header", false, "")
	c.Flags().Bool("rdma-buffer-pool", true, "")
	c.Flags().Int("rdma-copy-threads", 1, "")
	c.Flags().Int("service-threads", 0, "")
	c.Flags().StringArray(flagEngineOverride, []string{}, "")
	c.Flags().String("s3-driver", "default", "")
	c.Flags().String("part-size", "", "")
	c.Flags().String(flagObjectDataDedupeRatio, "", "")
	c.Flags().String(flagObjectDataDedupeUnit, "", "")
	c.Flags().String(flagObjectDataDedupeSalt, "", "")
	c.Flags().Bool(flagDeferVerification, false, "")
	c.Flags().Int("auth-version", 4, "")
	return c
}

func newVerifyLikeCmd() *cobra.Command {
	c := &cobra.Command{Use: "verify"}
	registerVerifyFlags(c.Flags())
	return c
}

func clearEnvDefaultsTestEnv(t *testing.T) {
	t.Helper()
	for _, key := range cliEnvKeys(t) {
		t.Setenv(key, "")
	}
}

// cliPackageDir is the cmd directory as the package loaded, so the source scan does not depend on
// a test's working directory after it has changed it.
var cliPackageDir, _ = os.Getwd()

// cliEnvKeys returns every environment variable the CLI reads, parsed from the sources so a new
// variable needs no edit here: the Env constants of internal/constants, and the constants or
// literal names passed to os.Getenv or os.LookupEnv in any non-test file of the CLI module.
func cliEnvKeys(t *testing.T) []string {
	t.Helper()
	moduleDir := filepath.Join(cliPackageDir, "..")
	fset := token.NewFileSet()
	envValues := map[string]string{}
	constFiles, err := filepath.Glob(filepath.Join(moduleDir, "internal", "constants", "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range constFiles {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, name := range vs.Names {
					if !strings.HasPrefix(name.Name, "Env") || i >= len(vs.Values) {
						continue
					}
					if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						envValues[name.Name] = strings.Trim(lit.Value, "\"`")
					}
				}
			}
		}
	}
	var sources []string
	err = filepath.WalkDir(moduleDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && path != moduleDir && (d.Name() == "vendor" || d.Name() == "testdata" || strings.HasPrefix(d.Name(), ".")) {
			return filepath.SkipDir
		}
		if !d.IsDir() && strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			sources = append(sources, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string]bool{}
	for _, path := range sources {
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.SelectorExpr:
				if ident, ok := node.X.(*ast.Ident); ok && ident.Name == "constants" {
					if value, ok := envValues[node.Sel.Name]; ok {
						keys[value] = true
					}
				}
			case *ast.CallExpr:
				sel, ok := node.Fun.(*ast.SelectorExpr)
				if !ok || len(node.Args) == 0 || !isOSEnvLookup(sel) {
					return true
				}
				if lit, ok := node.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					keys[strings.Trim(lit.Value, "\"`")] = true
				}
			}
			return true
		})
	}
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func TestCLIEnvKeysFindsEveryDefaultTheCLIReads(t *testing.T) {
	t.Chdir(t.TempDir())
	keys := cliEnvKeys(t)
	for _, want := range []string{"HOSTS", "THREADS", "S3_ENDPOINT", "S3_ENDPOINTS", "S3_BUCKET",
		"SPT_CHECKSUM", "SPT_S3_DRIVER", "SPT_INTERFACES", "SPT_HOST_INTERFACES", "RDMA_POOL_SHORTFALL", "SPT_ENGINE_OVERRIDES"} {
		if !slices.Contains(keys, want) {
			t.Fatalf("cliEnvKeys() = %v, missing %s", keys, want)
		}
	}
}

func isOSEnvLookup(sel *ast.SelectorExpr) bool {
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "os" && (sel.Sel.Name == "Getenv" || sel.Sel.Name == "LookupEnv")
}

func TestApplyEnvDefaultsToRunFlags(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	// Seed env
	t.Setenv("S3_ENDPOINT", "http://env:9000")
	t.Setenv("S3_ACCESS_KEY", "AKIA")
	t.Setenv("S3_SECRET_KEY", "SECRET")
	t.Setenv("S3_BUCKET", "bucket1")
	t.Setenv("HOSTS", "h1,h2")
	t.Setenv(constants.EnvSkipImagePull, "1")
	t.Cleanup(func() {
		os.Unsetenv("S3_ENDPOINT")
		os.Unsetenv("S3_ACCESS_KEY")
		os.Unsetenv("S3_SECRET_KEY")
		os.Unsetenv("S3_BUCKET")
		os.Unsetenv("HOSTS")
		os.Unsetenv(constants.EnvSkipImagePull)
	})

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	eps, _ := cmd.Flags().GetStringSlice("endpoints")
	if len(eps) != 1 || eps[0] != "http://env:9000" {
		t.Fatalf("endpoints not applied from env, got %v", eps)
	}
	if v, _ := cmd.Flags().GetString("endpoint"); v != "" {
		t.Fatalf("legacy endpoint flag should remain unset, got %q", v)
	}
	if v, _ := cmd.Flags().GetString("access-key"); v != "AKIA" {
		t.Fatalf("access-key not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetString("secret-key"); v != "SECRET" {
		t.Fatalf("secret-key not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetString("bucket"); v != "bucket1" {
		t.Fatalf("bucket not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetString("test-hosts"); v != "h1,h2" {
		t.Fatalf("test-hosts not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetBool(flagSkipImagePull); !v {
		t.Fatalf("skip-image-pull flag not applied from env")
	}
}

func TestApplyEnvDefaultsToRunFlags_S3Endpoints(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	// Only S3_ENDPOINTS is set; ensure endpoints are used and single endpoint not set
	t.Setenv("S3_ENDPOINTS", "http://s3a:9000,http://s3b:9000")
	t.Cleanup(func() { os.Unsetenv("S3_ENDPOINTS") })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}
	eps, _ := cmd.Flags().GetStringSlice("endpoints")
	if len(eps) != 2 || eps[0] != "http://s3a:9000" || eps[1] != "http://s3b:9000" {
		t.Fatalf("endpoints not applied from env, got %v", eps)
	}
	// endpoint should remain empty to avoid conflict
	if v, _ := cmd.Flags().GetString("endpoint"); v != "" {
		t.Fatalf("single endpoint should not be set when S3_ENDPOINTS present, got %q", v)
	}
}

func TestApplyEnvDefaultsToRunFlags_EndpointsFlagWins(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	// User provided endpoints flag; env should not override
	_ = cmd.Flags().Set("endpoints", "http://cli1:9000,http://cli2:9000")
	t.Setenv("S3_ENDPOINTS", "http://env1:9000,http://env2:9000")
	t.Cleanup(func() { os.Unsetenv("S3_ENDPOINTS") })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}
	eps, _ := cmd.Flags().GetStringSlice("endpoints")
	if len(eps) != 2 || eps[0] != "http://cli1:9000" || eps[1] != "http://cli2:9000" {
		t.Fatalf("endpoints env should not override flag, got %v", eps)
	}
}

func TestApplyEnvDefaults_RespectUserFlags(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	// User provided an explicit flag
	cmd.Flags().Set("endpoint", "http://cli:9000")
	cmd.Flags().Set(flagSkipImagePull, "true")
	t.Setenv("S3_ENDPOINT", "http://env:9000")
	t.Setenv(constants.EnvSkipImagePull, "0")
	t.Cleanup(func() {
		os.Unsetenv("S3_ENDPOINT")
		os.Unsetenv(constants.EnvSkipImagePull)
	})

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetString("endpoint"); v != "http://cli:9000" {
		t.Fatalf("env should not override user flag, got %q", v)
	}
	eps, _ := cmd.Flags().GetStringSlice("endpoints")
	if len(eps) != 0 {
		t.Fatalf("endpoints slice should remain user-provided (empty), got %v", eps)
	}
	if v, _ := cmd.Flags().GetBool(flagSkipImagePull); !v {
		t.Fatalf("env should not override skip-image-pull flag")
	}
}

func TestApplyEnvDefaultsToRunFlags_ThreadsFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	// Ensure user did not set --threads
	// Provide THREADS through env
	t.Setenv("THREADS", "16")
	t.Cleanup(func() { os.Unsetenv("THREADS") })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetInt("threads"); v != 16 {
		t.Fatalf("threads not applied from THREADS env, got %d want 16", v)
	}
}

func TestApplyEnvDefaultsToVerifyFlags(t *testing.T) {
	cmd := newVerifyLikeCmd()
	clearEnvDefaultsTestEnv(t)
	t.Setenv("HOSTS", "v1,v2")
	t.Cleanup(func() { os.Unsetenv("HOSTS") })

	if err := applyEnvDefaultsToVerifyFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToVerifyFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetString("test-hosts"); v != "v1,v2" {
		t.Fatalf("verify test-hosts not applied from env, got %q", v)
	}

	// Now ensure explicit flag wins
	cmd = newVerifyLikeCmd()
	_ = cmd.Flags().Set("test-hosts", "cli1,cli2")
	if err := applyEnvDefaultsToVerifyFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToVerifyFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetString("test-hosts"); v != "cli1,cli2" {
		t.Fatalf("user flag should win, got %q", v)
	}
}

func TestApplyEnvDefaultsToVerifyFlags_NicPlan(t *testing.T) {
	clearEnvDefaultsTestEnv(t)
	t.Setenv(constants.EnvInterfaces, "auto")
	t.Setenv("S3_ENDPOINTS", "http://192.0.2.101:9000,http://192.0.2.102:9000")
	t.Setenv("S3_ENDPOINT", "http://192.0.2.200:9000")
	t.Setenv("THREADS", "64")

	cmd := newVerifyLikeCmd()
	if err := applyEnvDefaultsToVerifyFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToVerifyFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetString(flagInterfaces); v != "auto" {
		t.Fatalf("interfaces = %q", v)
	}
	if v, _ := cmd.Flags().GetStringSlice("endpoints"); strings.Join(v, ",") != "http://192.0.2.101:9000,http://192.0.2.102:9000" {
		t.Fatalf("endpoints = %v", v)
	}
	if v, _ := cmd.Flags().GetInt("threads"); v != 64 {
		t.Fatalf("threads = %d", v)
	}

	cmd = newVerifyLikeCmd()
	_ = cmd.Flags().Set(flagInterfaces, "ens2np0")
	_ = cmd.Flags().Set("endpoints", "http://192.0.2.103:9000")
	_ = cmd.Flags().Set("threads", "8")
	if err := applyEnvDefaultsToVerifyFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToVerifyFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetString(flagInterfaces); v != "ens2np0" {
		t.Fatalf("user interfaces should win, got %q", v)
	}
	if v, _ := cmd.Flags().GetStringSlice("endpoints"); strings.Join(v, ",") != "http://192.0.2.103:9000" {
		t.Fatalf("user endpoints should win, got %v", v)
	}
	if v, _ := cmd.Flags().GetInt("threads"); v != 8 {
		t.Fatalf("user threads should win, got %d", v)
	}
}

func TestApplyEnvDefaultsToVerifyFlags_SingleEndpoint(t *testing.T) {
	clearEnvDefaultsTestEnv(t)
	t.Setenv(constants.EnvInterfaces, "auto")
	t.Setenv("S3_ENDPOINT", "http://192.0.2.200:9000")
	cmd := newVerifyLikeCmd()
	if err := applyEnvDefaultsToVerifyFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToVerifyFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetStringSlice("endpoints"); strings.Join(v, ",") != "http://192.0.2.200:9000" {
		t.Fatalf("endpoints = %v", v)
	}
}

// Without a NIC set, verify only lists NICs: the endpoint and THREADS variables are not read,
// so a malformed one does not fail verify, while HOSTS and RDMA_ENABLED still apply.
func TestApplyEnvDefaultsToVerifyFlags_WithoutNicSet(t *testing.T) {
	unused := []struct{ key, value string }{
		{constants.EnvThreads, "many"},
		{constants.EnvS3Endpoints, `"unterminated`},
		{constants.EnvS3Endpoint, `"unterminated`},
	}
	routes := []struct {
		name       string
		interfaces string
		flag       *string
	}{
		{"no interfaces", "", nil},
		{"blank SPT_INTERFACES", "  ", nil},
		{"--interfaces \"\" over SPT_INTERFACES", "auto", new(string)},
	}
	for _, route := range routes {
		for _, variable := range unused {
			t.Run(route.name+", "+variable.key, func(t *testing.T) {
				clearEnvDefaultsTestEnv(t)
				t.Setenv(constants.EnvInterfaces, route.interfaces)
				t.Setenv(variable.key, variable.value)
				t.Setenv("HOSTS", "v1,v2")
				t.Setenv(constants.EnvRdmaEnabled, "true")
				cmd := newVerifyLikeCmd()
				if route.flag != nil {
					_ = cmd.Flags().Set(flagInterfaces, *route.flag)
				}
				if err := applyEnvDefaultsToVerifyFlags(cmd); err != nil {
					t.Fatalf("listing NICs must not read %s: %v", variable.key, err)
				}
				if v, _ := cmd.Flags().GetString(flagInterfaces); strings.TrimSpace(v) != "" {
					t.Fatalf("interfaces = %q", v)
				}
				if cmd.Flags().Changed("endpoints") || cmd.Flags().Changed("threads") {
					t.Fatal("the endpoints and threads flags stay unset")
				}
				if v, _ := cmd.Flags().GetString("test-hosts"); v != "v1,v2" {
					t.Fatalf("test-hosts = %q", v)
				}
				if v, _ := cmd.Flags().GetBool("use-rdma"); !v {
					t.Fatal("use-rdma not applied from env")
				}
			})
		}
	}
}

func TestApplyEnvDefaultsToVerifyFlags_NicSetReadsWorkloadEnv(t *testing.T) {
	malformed := []struct{ key, value, want string }{
		{constants.EnvThreads, "many", `invalid THREADS value "many"`},
		{constants.EnvS3Endpoints, `"unterminated`, "--endpoints"},
		{constants.EnvS3Endpoint, `"unterminated`, "--endpoints"},
	}
	for _, fromFlag := range []bool{false, true} {
		for _, variable := range malformed {
			t.Run(fmt.Sprintf("flag %v, %s", fromFlag, variable.key), func(t *testing.T) {
				clearEnvDefaultsTestEnv(t)
				t.Setenv(variable.key, variable.value)
				cmd := newVerifyLikeCmd()
				if fromFlag {
					_ = cmd.Flags().Set(flagInterfaces, "ens2np0")
				} else {
					t.Setenv(constants.EnvInterfaces, "auto")
				}
				err := applyEnvDefaultsToVerifyFlags(cmd)
				if err == nil || !strings.Contains(err.Error(), variable.want) {
					t.Fatalf("error = %v, want %q", err, variable.want)
				}
			})
		}
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvRdmaEnabled, "true")
	t.Setenv(constants.EnvRdmaLocalIP, "10.247.128.125")
	t.Setenv(constants.EnvRdmaDevice, "mlx5_0")
	t.Setenv(constants.EnvRdmaLogLevel, "DEBUG")
	t.Setenv(constants.EnvRdmaThreshold, "4194304")
	t.Setenv(constants.EnvRdmaTimeout, "60000")
	t.Setenv(constants.EnvRdmaFallback, "false")
	t.Cleanup(func() {
		os.Unsetenv(constants.EnvRdmaEnabled)
		os.Unsetenv(constants.EnvRdmaLocalIP)
		os.Unsetenv(constants.EnvRdmaDevice)
		os.Unsetenv(constants.EnvRdmaLogLevel)
		os.Unsetenv(constants.EnvRdmaThreshold)
		os.Unsetenv(constants.EnvRdmaTimeout)
		os.Unsetenv(constants.EnvRdmaFallback)
	})

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetBool("use-rdma"); !v {
		t.Fatal("use-rdma not applied from SPT_RDMA env")
	}
	if v, _ := cmd.Flags().GetString("rdma-local-ip"); v != "10.247.128.125" {
		t.Fatalf("rdma-local-ip not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetString("rdma-device"); v != "mlx5_0" {
		t.Fatalf("rdma-device not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetString("rdma-log-level"); v != "DEBUG" {
		t.Fatalf("rdma-log-level not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetString("rdma-threshold"); v != "4194304" {
		t.Fatalf("rdma-threshold not applied from env, got %q", v)
	}
	if v, _ := cmd.Flags().GetInt64("rdma-timeout-ms"); v != 60000 {
		t.Fatalf("rdma-timeout-ms not applied from env, got %d", v)
	}
	if v, _ := cmd.Flags().GetBool("rdma-fallback"); v {
		t.Fatal("rdma-fallback not applied from env (expected false)")
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaAllowMissingBytesHeaderFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	t.Setenv(constants.EnvRdmaAllowMissingBytesHeader, "true")

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetBool("rdma-allow-missing-bytes-header"); !v {
		t.Fatal("rdma-allow-missing-bytes-header not applied from env")
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaBufferPoolDisabledFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	t.Setenv(constants.EnvRdmaBufferPool, "false")
	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v, _ := cmd.Flags().GetBool("rdma-buffer-pool"); v {
		t.Fatal("rdma-buffer-pool=false not applied from env")
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaCopyThreadsFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	t.Setenv(constants.EnvRdmaCopyThreads, "4")
	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v, _ := cmd.Flags().GetInt("rdma-copy-threads"); v != 4 {
		t.Fatalf("rdma-copy-threads not applied from env, got %d", v)
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaCopyThreadsFlagWinsOverEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	t.Setenv(constants.EnvRdmaCopyThreads, "4")
	_ = cmd.Flags().Set("rdma-copy-threads", "2")
	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v, _ := cmd.Flags().GetInt("rdma-copy-threads"); v != 2 {
		t.Fatalf("rdma-copy-threads = %d, want the flag value 2", v)
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaInvalidCopyThreads(t *testing.T) {
	for _, value := range []string{"abc", "0", "-2", "1.5"} {
		t.Run(value, func(t *testing.T) {
			cmd := newRunLikeCmd()
			clearEnvDefaultsTestEnv(t)
			t.Setenv(constants.EnvRdmaCopyThreads, value)

			err := applyEnvDefaultsToRunFlags(cmd)
			if err == nil {
				t.Fatalf("expected error for %s=%q", constants.EnvRdmaCopyThreads, value)
			}
			if !strings.Contains(err.Error(), constants.EnvRdmaCopyThreads) {
				t.Errorf("error should mention %s, got: %v", constants.EnvRdmaCopyThreads, err)
			}
		})
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaAllowMissingBytesHeaderFlagWinsOverEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	t.Setenv(constants.EnvRdmaAllowMissingBytesHeader, "true")
	if err := cmd.Flags().Set("rdma-allow-missing-bytes-header", "false"); err != nil {
		t.Fatal(err)
	}

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetBool("rdma-allow-missing-bytes-header"); v {
		t.Fatal("explicit --rdma-allow-missing-bytes-header=false must win over env")
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaFlagWinsOverEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	// User explicitly sets --use-rdma=false on CLI
	_ = cmd.Flags().Set("use-rdma", "false")

	// Env says true
	t.Setenv(constants.EnvRdmaEnabled, "true")
	t.Cleanup(func() { os.Unsetenv(constants.EnvRdmaEnabled) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	// Explicit CLI flag should win
	if v, _ := cmd.Flags().GetBool("use-rdma"); v {
		t.Fatal("CLI flag --use-rdma=false should win over SPT_RDMA=true env")
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaInvalidThreshold(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvRdmaThreshold, "not-a-number")
	t.Cleanup(func() { os.Unsetenv(constants.EnvRdmaThreshold) })

	err := applyEnvDefaultsToRunFlags(cmd)
	if err == nil {
		t.Fatal("expected error for invalid RDMA_THRESHOLD_BYTES value")
	}
	if !strings.Contains(err.Error(), constants.EnvRdmaThreshold) {
		t.Errorf("error should mention %s, got: %v", constants.EnvRdmaThreshold, err)
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaInvalidTimeout(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvRdmaTimeout, "abc")
	t.Cleanup(func() { os.Unsetenv(constants.EnvRdmaTimeout) })

	err := applyEnvDefaultsToRunFlags(cmd)
	if err == nil {
		t.Fatal("expected error for invalid RDMA_TIMEOUT_MS value")
	}
	if !strings.Contains(err.Error(), constants.EnvRdmaTimeout) {
		t.Errorf("error should mention %s, got: %v", constants.EnvRdmaTimeout, err)
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaHumanizedThreshold(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvRdmaThreshold, "256KB")
	t.Cleanup(func() { os.Unsetenv(constants.EnvRdmaThreshold) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}
	if v, _ := cmd.Flags().GetString("rdma-threshold"); v != "256KB" {
		t.Fatalf("rdma-threshold not applied from env, got %q", v)
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaInvalidBoolIgnored(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	// Invalid bool for SPT_RDMA should be silently ignored (not error)
	t.Setenv(constants.EnvRdmaEnabled, "maybe")
	t.Cleanup(func() { os.Unsetenv(constants.EnvRdmaEnabled) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("expected no error for invalid SPT_RDMA bool, got: %v", err)
	}

	// Flag should remain at default (false)
	if v, _ := cmd.Flags().GetBool("use-rdma"); v {
		t.Fatal("use-rdma should remain false when SPT_RDMA has invalid bool value")
	}
}

func TestApplyEnvDefaultsToRunFlags_RdmaInvalidFallbackIgnored(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	// Invalid bool for RDMA_FALLBACK_ENABLED should be silently ignored
	t.Setenv(constants.EnvRdmaFallback, "sometimes")
	t.Cleanup(func() { os.Unsetenv(constants.EnvRdmaFallback) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("expected no error for invalid RDMA_FALLBACK_ENABLED, got: %v", err)
	}

	// Flag should remain at default (false)
	if v, _ := cmd.Flags().GetBool("rdma-fallback"); v {
		t.Fatal("rdma-fallback should remain false (default) when env has invalid bool")
	}
}

func TestApplyEnvDefaultsToVerifyFlags_RdmaFromEnv(t *testing.T) {
	cmd := newVerifyLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvRdmaEnabled, "1")
	t.Cleanup(func() { os.Unsetenv(constants.EnvRdmaEnabled) })

	if err := applyEnvDefaultsToVerifyFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToVerifyFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetBool("use-rdma"); !v {
		t.Fatal("use-rdma not applied from SPT_RDMA env for verify")
	}
}

func TestApplyEnvDefaultsToRunFlags_ServiceThreadsFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvServiceThreads, "32")
	t.Cleanup(func() { os.Unsetenv(constants.EnvServiceThreads) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetInt("service-threads"); v != 32 {
		t.Errorf("service-threads not applied from env, got %d, want 32", v)
	}
}

func TestApplyEnvDefaultsToRunFlags_ServiceThreadsFlagOverridesEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvServiceThreads, "32")
	t.Cleanup(func() { os.Unsetenv(constants.EnvServiceThreads) })

	// Simulate explicit flag usage
	_ = cmd.Flags().Set("service-threads", "16")

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetInt("service-threads"); v != 16 {
		t.Errorf("explicit flag should override env, got %d, want 16", v)
	}
}

func TestApplyEnvDefaultsToRunFlags_ServiceThreadsInvalidEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvServiceThreads, "not-a-number")
	t.Cleanup(func() { os.Unsetenv(constants.EnvServiceThreads) })

	err := applyEnvDefaultsToRunFlags(cmd)
	if err == nil {
		t.Fatal("expected error for invalid SPT_SERVICE_THREADS value")
	}
	if !strings.Contains(err.Error(), constants.EnvServiceThreads) {
		t.Errorf("error should mention env var name, got: %v", err)
	}
}

func TestApplyEnvDefaultsToRunFlags_EngineOverridesFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvEngineOverrides, "storage.driver.threads=6; storage.net.http.max.chunk.size=1048576")
	t.Cleanup(func() { os.Unsetenv(constants.EnvEngineOverrides) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	got, _ := cmd.Flags().GetStringArray(flagEngineOverride)
	want := []string{"storage.driver.threads=6", "storage.net.http.max.chunk.size=1048576"}
	if len(got) != len(want) {
		t.Fatalf("engine overrides = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("engine overrides = %v, want %v", got, want)
		}
	}
}

// A URI argument from SPT_ENGINE_OVERRIDES reaches the generated defaults as the text typed, as from
// --engine-override.
func TestApplyEnvDefaultsToRunFlags_EngineOverrideUriArgFromEnvIsText(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvEngineOverrides, "storage.net.http.uri.args.tid=0012; storage.driver.threads=6")
	t.Cleanup(func() { os.Unsetenv(constants.EnvEngineOverrides) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}
	overrides, _ := cmd.Flags().GetStringArray(flagEngineOverride)
	data, err := scenario.GenerateDefaults(scenario.Params{
		WorkloadType:    "write",
		Endpoint:        "http://127.0.0.1:9000",
		AccessKey:       "testkey",
		SecretKey:       "testsecret",
		Bucket:          "testbucket",
		Threads:         4,
		EngineOverrides: overrides,
	})
	if err != nil {
		t.Fatalf("GenerateDefaults error: %v", err)
	}
	if !strings.Contains(string(data), `tid: "0012"`) || !strings.Contains(string(data), "threads: 6") {
		t.Fatalf("defaults should hold tid as the text 0012 and threads as 6, got:\n%s", data)
	}
}

func TestApplyEnvDefaultsToRunFlags_EngineOverrideFlagWinsOverEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	_ = cmd.Flags().Set(flagEngineOverride, "storage.driver.threads=8")
	t.Setenv(constants.EnvEngineOverrides, "storage.driver.threads=6")
	t.Cleanup(func() { os.Unsetenv(constants.EnvEngineOverrides) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	got, _ := cmd.Flags().GetStringArray(flagEngineOverride)
	if len(got) != 1 || got[0] != "storage.driver.threads=8" {
		t.Fatalf("engine override flag should win over env, got %v", got)
	}
}

func TestApplyEnvDefaultsToRunFlags_PartSizeFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvPartSize, "64MB")
	t.Cleanup(func() { os.Unsetenv(constants.EnvPartSize) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetString("part-size"); v != "64MB" {
		t.Fatalf("part-size not applied from env, got %q", v)
	}
}

func TestApplyEnvDefaultsToRunFlags_PartSizeFlagWinsOverEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	_ = cmd.Flags().Set("part-size", "32MB")

	t.Setenv(constants.EnvPartSize, "64MB")
	t.Cleanup(func() { os.Unsetenv(constants.EnvPartSize) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	if v, _ := cmd.Flags().GetString("part-size"); v != "32MB" {
		t.Fatal("CLI flag --part-size should win over SPT_PART_SIZE env")
	}
}

func TestApplyEnvDefaultsToRunFlags_PartSizeInvalidEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvPartSize, "not-a-size")
	t.Cleanup(func() { os.Unsetenv(constants.EnvPartSize) })

	err := applyEnvDefaultsToRunFlags(cmd)
	if err == nil {
		t.Fatal("expected error for invalid SPT_PART_SIZE value")
	}
	if !strings.Contains(err.Error(), constants.EnvPartSize) {
		t.Errorf("error should mention env var name, got: %v", err)
	}
}

func TestApplyEnvDefaultsToRunFlags_S3DriverFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvS3Driver, "aws")
	t.Cleanup(func() { os.Unsetenv(constants.EnvS3Driver) })

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, _ := cmd.Flags().GetString("s3-driver")
	if got != "aws" {
		t.Errorf("expected s3-driver=aws from env, got %q", got)
	}
}

func TestApplyEnvDefaultsToRunFlags_S3DriverFlagWinsOverEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvS3Driver, "aws")
	t.Cleanup(func() { os.Unsetenv(constants.EnvS3Driver) })

	_ = cmd.Flags().Set("s3-driver", "rdma") // explicit flag

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, _ := cmd.Flags().GetString("s3-driver")
	if got != "rdma" {
		t.Errorf("expected s3-driver=rdma (CLI flag should win), got %q", got)
	}
}

func TestApplyEnvDefaultsToRunFlags_DeferVerificationFromEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvDeferVerification, "true")

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	got, _ := cmd.Flags().GetBool(flagDeferVerification)
	if !got {
		t.Fatal("defer-verification flag was not enabled from env")
	}
	if _, ok := cmd.Annotations[envAppliedAnnotationPrefix+flagDeferVerification]; !ok {
		t.Fatal("defer-verification env application was not annotated")
	}
}

func TestApplyEnvDefaultsToRunFlags_DeferVerificationRejectsInvalidEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvDeferVerification, "sometimes")

	err := applyEnvDefaultsToRunFlags(cmd)
	if err == nil {
		t.Fatal("invalid deferred-verification environment value was accepted")
	}
	if !strings.Contains(err.Error(), constants.EnvDeferVerification) {
		t.Fatalf("error %q does not identify %s", err, constants.EnvDeferVerification)
	}
}

func TestApplyEnvDefaultsToRunFlags_DeferVerificationFlagWinsOverEnv(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)

	t.Setenv(constants.EnvDeferVerification, "true")
	if err := cmd.Flags().Set(flagDeferVerification, "false"); err != nil {
		t.Fatal(err)
	}

	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	got, _ := cmd.Flags().GetBool(flagDeferVerification)
	if got {
		t.Fatal("explicit --defer-verification=false did not win over env")
	}
}
