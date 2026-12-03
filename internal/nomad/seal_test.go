package nomad

import (
	"crypto/rand"
	"testing"

	"golang.org/x/crypto/nacl/box"
)

func TestIsolation_I1_OnlyTheAssignedSlotReadsItsRunnerConfiguration(t *testing.T) {
	mine, minePriv, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	other, otherPriv, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	key, err := DecodeKey(EncodeKey(mine))
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := seal(`{"jit":"secret"}`, key)
	if err != nil {
		t.Fatal(err)
	}

	if got, err := unseal(sealed, mine, minePriv); err != nil || got != `{"jit":"secret"}` {
		t.Fatalf("the assigned slot cannot read its configuration: %q, %v", got, err)
	}
	if got, err := unseal(sealed, other, otherPriv); err == nil {
		t.Fatalf("another slot read the configuration: %q", got)
	}
}
