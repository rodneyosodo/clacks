package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rodneyosodo/clacks/internal/crypto"
)

// TestResolveKeyRefusesBadKeyFile: an existing but unparseable key file is
// fatal and left untouched. The previous behaviour silently generated and
// overwrote it with a fresh key, so the machine encrypted records under a
// key no other machine holds (and vice versa).
func TestResolveKeyRefusesBadKeyFile(t *testing.T) {
	dir := t.TempDir()
	kp := filepath.Join(dir, "key")
	if err := os.WriteFile(kp, []byte("not a mnemonic\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CLACKS_KEY", "")
	t.Setenv("CLACKS_KEY_FILE", kp)

	if _, err := resolveKey(); err == nil || !strings.Contains(err.Error(), "bad key file") {
		t.Fatalf("resolveKey err = %v, want a bad-key-file failure", err)
	}
	data, err := os.ReadFile(kp)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "not a mnemonic\n" {
		t.Fatalf("key file was overwritten: %q", data)
	}
}

func TestResolveKeyGeneratesWhenMissing(t *testing.T) {
	dir := t.TempDir()
	kp := filepath.Join(dir, "sub", "key")
	t.Setenv("CLACKS_KEY", "")
	t.Setenv("CLACKS_KEY_FILE", kp)

	k, err := resolveKey()
	if err != nil {
		t.Fatal(err)
	}
	again, err := resolveKey()
	if err != nil {
		t.Fatal(err)
	}
	if again != k {
		t.Fatal("second resolveKey generated a different key instead of reading the file")
	}
}

func TestResolveKeyReadsValidFile(t *testing.T) {
	want, err := crypto.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	m, err := crypto.ToMnemonic(want)
	if err != nil {
		t.Fatal(err)
	}
	kp := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(kp, []byte(m+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CLACKS_KEY", "")
	t.Setenv("CLACKS_KEY_FILE", kp)

	got, err := resolveKey()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatal("resolveKey did not return the key file's key")
	}
}
