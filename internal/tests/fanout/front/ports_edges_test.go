package front

import "testing"

func TestListenSetAddressFormsAndChanges(t *testing.T) {
	specs, err := ParseListenSet("listen 127.0.0.1:8080;\nlisten [::]:8443 ssl;\nlisten ;\nlisten invalid;", "")
	if err != nil || len(specs) != 2 || specs[0].Port != 8080 || specs[1].Port != 8443 || !specs[1].TLS {
		t.Fatalf("listeners: %v %v", specs, err)
	}
	reversed := []ListenSpec{specs[1], specs[0]}
	if !sameSet(specs, reversed) || specs[0].Port != 8080 {
		t.Fatal("order comparison changed listeners")
	}
	reversed[0].TLS = false
	if sameSet(specs, reversed) || sameSet(specs, specs[:1]) {
		t.Fatal("listener changes were ignored")
	}
}
