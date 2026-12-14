package leaseworker

import "testing"

func TestGrantValidationAndDigestStability(t *testing.T) {
	base := Spec{
		Workspace:      "/tmp/ws",
		Command:        []string{"/bin/true"},
		MemoryBytes:    1 << 26,
		CPUPercent:     100,
		TimeoutSeconds: 30,
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("base spec invalid: %v", err)
	}
	d0 := base.Digest("/tmp/ws")
	if got, err := formatVisibleDevices(base, nil); err != nil || got != "" {
		t.Fatalf("empty devices: got=%q err=%v", got, err)
	}
	if _, err := formatVisibleDevices(base, []int64{0}); err == nil {
		t.Fatal("expected error injecting GPU into CPU-only spec")
	}

	withGPU := base
	withGPU.Accelerators = []AcceleratorSpec{{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 16384}}
	withGPU.MaxOpenFiles = 1024
	if err := withGPU.Validate(); err != nil {
		t.Fatalf("gpu spec invalid: %v", err)
	}
	if withGPU.Digest("/tmp/ws") == d0 {
		t.Fatal("expected digest to change when accelerators/max_open_files are set")
	}
	got, err := formatVisibleDevices(withGPU, []int64{0, 2})
	if err != nil || got != "0,2" {
		t.Fatalf("formatVisibleDevices=%q err=%v", got, err)
	}
	for _, bad := range [][]int64{{0}, {0, 0}, {-1, 0}} {
		if _, err := formatVisibleDevices(withGPU, bad); err == nil {
			t.Fatalf("expected error for invalid devices %v", bad)
		}
	}

	dup := base
	dup.Accelerators = []AcceleratorSpec{{Model: "l4", Count: 1}, {Model: "l4", Count: 1}}
	if err := dup.Validate(); err == nil {
		t.Fatal("expected duplicate model error")
	}

	unit, err := NewUnitName()
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateUnit(unit); err != nil {
		t.Fatalf("generated unit invalid: %v", err)
	}
	for _, bad := range []string{"", "foo.service", "nectere-lease-XYZ.service", "../nectere-lease-0123456789abcdef0123456789abcdef.service"} {
		if err := ValidateUnit(bad); err == nil {
			t.Fatalf("accepted invalid unit %q", bad)
		}
	}
}
