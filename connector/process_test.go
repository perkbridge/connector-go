//go:build unix

package connector

import (
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestMain turns the test binary into a connector program when asked to.
func TestMain(m *testing.M) {
	if mode := os.Getenv("CONNECTOR_TEST_PROGRAM"); mode != "" {
		Serve(&fake{
			connect: func(_ context.Context, e Env) (Session, error) {
				if e.Params.Get("url") != "https://venue" || e.Credentials.Reveal("password") != "pw-1" {
					return Session{State: NeedsSignIn, Detail: "wrong inputs"}, nil
				}
				return Session{State: Connected}, nil
			},
			place:      func(context.Context, OrderRequest) Outcome { select {} },
			disconnect: func(context.Context) error { println("disconnected"); return nil },
		})
	}
	os.Exit(m.Run())
}

// program starts a connector as the platform does: a socket pair on fd 3.
func program(t *testing.T, creds string) (r *rig, cmd *exec.Cmd, stderr *bytes.Buffer) {
	t.Helper()
	dir := t.TempDir()
	for name, text := range map[string]string{"creds": creds, "props": "url=https://venue\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	ours, theirs := os.NewFile(uintptr(fds[0]), "ours"), os.NewFile(uintptr(fds[1]), "theirs")
	conn, err := net.FileConn(ours)
	_ = ours.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	stderr = &bytes.Buffer{}
	cmd = exec.Command(os.Args[0])
	cmd.Env = []string{"CONNECTOR_TEST_PROGRAM=1", "PERKBRIDGE_CONNECTOR_CREDENTIALS=" + filepath.Join(dir, "creds"),
		"PERKBRIDGE_CONNECTOR_PROPERTIES=" + filepath.Join(dir, "props")}
	cmd.ExtraFiles, cmd.Stderr = []*os.File{theirs}, stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = theirs.Close()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return &rig{t: t, conn: conn}, cmd, stderr
}

func TestServeIsAWholeProgram(t *testing.T) {
	t.Parallel()
	r, cmd, stderr := program(t, `{"password":"pw-1"}`)
	if res := r.call(1, "connect", 5000, `{"rate_budget_per_second":4}`); res["result"].(map[string]any)["state"] != "connected" {
		t.Fatal(res)
	}
	_ = r.conn.Close()
	if err := cmd.Wait(); err != nil || !strings.Contains(stderr.String(), "disconnected") {
		t.Fatalf("%v: %s", err, stderr)
	}
}

func TestAHungOrderEndsTheProgram(t *testing.T) {
	t.Parallel()
	r, cmd, stderr := program(t, `{"password":"pw-1"}`)
	if status, _ := outcomeOf(t, r.call(1, "place", 5000, placeArgs)); status != "uncertain" {
		t.Fatal(status)
	}
	start := time.Now()
	_ = cmd.Wait()
	if cmd.ProcessState.ExitCode() != 70 || time.Since(start) > 2*time.Second || !strings.Contains(stderr.String(), "place did not return") {
		t.Fatalf("%v after %v: %s", cmd.ProcessState, time.Since(start), stderr)
	}
}

func TestABadLoginEndsTheProgramWithoutShowingIt(t *testing.T) {
	_, cmd, stderr := program(t, `{"password": "pw-1"}`)
	_ = cmd.Wait()
	if cmd.ProcessState.ExitCode() != 78 || stderr.Len() == 0 || strings.Contains(stderr.String(), "pw-1") {
		t.Fatalf("%v: %s", cmd.ProcessState, stderr)
	}
}
