package leaseworker

import (
	"errors"
	"os"
	"strings"
	"testing"
)

func TestValidateUnit(t *testing.T) {
	valid := []string{
		"nectere-lease-0123456789abcdef0123456789abcdef.service",
		"nectere-lease-ffffffffffffffffffffffffffffffff.service",
		"nectere-lease-00000000000000000000000000000000.service",
	}
	for _, u := range valid {
		if err := ValidateUnit(u); err != nil {
			t.Errorf("ValidateUnit(%q) rejected valid unit: %v", u, err)
		}
	}
	invalid := []string{
		"",
		"nectere-lease-0123456789abcdef0123456789abcde.service",   // 31 hex chars
		"nectere-lease-0123456789abcdef0123456789abcdef0.service", // 33 hex chars
		"nectere-lease-0123456789ABCDEF0123456789abcdef.service",  // uppercase
		"nectere-lease-0123456789abcdef0123456789abcdeg.service",  // non-hex
		"nectere-lease-0123456789abcdef0123456789abcdef.scope",    // wrong suffix
		"other-prefix-0123456789abcdef0123456789abcdef.service",   // wrong prefix
		"../nectere-lease-0123456789abcdef0123456789abcdef.service",
		"nectere-lease-0123456789abcdef0123456789abcdef.service\n",
		"nectere-lease-%n0123456789abcdef0123456789abcd.service",
	}
	for _, u := range invalid {
		if err := ValidateUnit(u); err == nil {
			t.Errorf("ValidateUnit(%q) accepted invalid unit", u)
		}
	}
}

func TestVerifyCgroupValues(t *testing.T) {
	unit := "nectere-lease-0123456789abcdef0123456789abcdef.service"
	spec := Spec{
		Workspace:      "/tmp/ws",
		Command:        []string{"/bin/echo", "ok"},
		MemoryBytes:    128 << 20,
		CPUPercent:     25,
		TimeoutSeconds: 10,
	}
	cgLine := "0::/user.slice/user-1000.slice/user@1000.service/app.slice/" + unit + "\n"
	goodFiles := map[string]string{
		"memory.max":      "134217728\n",
		"memory.swap.max": "0\n",
		"pids.max":        "64\n",
		"cpu.max":         "25000 100000\n",
	}
	reader := func(files map[string]string) func(string) ([]byte, error) {
		return func(name string) ([]byte, error) {
			v, ok := files[name]
			if !ok {
				return nil, os.ErrNotExist
			}
			return []byte(v), nil
		}
	}

	if err := verifyCgroupValues(cgLine, unit, spec, reader(goodFiles)); err != nil {
		t.Fatalf("valid cgroup rejected: %v", err)
	}

	cases := []struct {
		name   string
		cgLine string
		unit   string
		mutate func(map[string]string)
	}{
		{
			name:   "wrong unit basename",
			cgLine: "0::/user.slice/user-1000.slice/other.service\n",
			unit:   unit,
		},
		{
			name:   "hybrid cgroup v1 lines",
			cgLine: "1:name=systemd:/foo\n0::/user.slice/" + unit + "\n",
			unit:   unit,
		},
		{
			name:   "memory max unlimited",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["memory.max"] = "max\n" },
		},
		{
			name:   "memory max exceeds spec",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["memory.max"] = "134217729\n" },
		},
		{
			name:   "memory max below spec",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["memory.max"] = "67108864\n" },
		},
		{
			name:   "memory max zero",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["memory.max"] = "0\n" },
		},
		{
			name:   "swap enabled",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["memory.swap.max"] = "4096\n" },
		},
		{
			name:   "pids exceeds maxTasks",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["pids.max"] = "65\n" },
		},
		{
			name:   "pids below maxTasks",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["pids.max"] = "32\n" },
		},
		{
			name:   "cpu unlimited",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["cpu.max"] = "max 100000\n" },
		},
		{
			name:   "cpu exceeds spec",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["cpu.max"] = "25001 100000\n" },
		},
		{
			name:   "cpu below spec",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { m["cpu.max"] = "10000 100000\n" },
		},
		{
			name:   "missing memory.max",
			cgLine: cgLine,
			unit:   unit,
			mutate: func(m map[string]string) { delete(m, "memory.max") },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			files := make(map[string]string, len(goodFiles))
			for k, v := range goodFiles {
				files[k] = v
			}
			if tc.mutate != nil {
				tc.mutate(files)
			}
			if err := verifyCgroupValues(tc.cgLine, tc.unit, spec, reader(files)); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestVerifySandboxMountInfo(t *testing.T) {
	validMountInfo := strings.Join([]string{
		"100 99 0:42 / / ro,nosuid,nodev - tmpfs tmpfs rw,size=1024k",
		"101 100 8:1 /usr/bin /usr/bin ro,nosuid,nodev - ext4 /dev/sda1 rw",
		"102 100 8:1 /usr/lib /usr/lib ro,nosuid,nodev - ext4 /dev/sda1 rw",
		"111 100 8:1 /usr/include /usr/include ro,nosuid,nodev - ext4 /dev/sda1 rw",
		"112 100 8:1 /usr/share /usr/share ro,nosuid,nodev - ext4 /dev/sda1 rw",
		"103 100 0:43 / /proc rw,nosuid,nodev,noexec - proc proc rw",
		"104 100 0:44 / /dev rw,nosuid - tmpfs tmpfs rw",
		"105 100 0:45 / /tmp rw,nosuid,nodev - tmpfs tmpfs rw",
		"106 100 8:1 /srv/work /workspace ro,nosuid,nodev - ext4 /dev/sda1 rw",
		"107 106 8:1 /srv/work/out /workspace/out rw,nosuid,nodev - ext4 /dev/sda1 rw",
		"108 106 8:1 /srv/work/sub\\040dir /workspace/sub\\040dir rw,nosuid,nodev - ext4 /dev/sda1 rw",
	}, "\n")

	if err := verifySandboxMountInfo(validMountInfo, []string{"out", "sub dir"}); err != nil {
		t.Fatalf("valid mountinfo rejected: %v", err)
	}

	cases := []struct {
		name      string
		info      string
		writeDirs []string
	}{
		{
			name:      "empty mountinfo",
			info:      "",
			writeDirs: nil,
		},
		{
			name:      "truncated mountinfo",
			info:      validMountInfo + "\n[output truncated]",
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "root is writable",
			info:      strings.Replace(validMountInfo, "/ / ro,", "/ / rw,", 1),
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "workspace is writable",
			info:      strings.Replace(validMountInfo, "/workspace ro,", "/workspace rw,", 1),
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "missing write grant",
			info:      validMountInfo,
			writeDirs: []string{"out", "sub dir", "missing"},
		},
		{
			name:      "write grant mounted ro",
			info:      strings.Replace(validMountInfo, "/workspace/out rw,", "/workspace/out ro,", 1),
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "write grant on ro superblock",
			info:      strings.Replace(validMountInfo, "/workspace/out rw,nosuid,nodev - ext4 /dev/sda1 rw", "/workspace/out rw,nosuid,nodev - ext4 /dev/sda1 ro", 1),
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "unexpected writable workspace subpath",
			info:      validMountInfo,
			writeDirs: []string{"out"},
		},
		{
			name:      "leaked host home mount",
			info:      validMountInfo + "\n109 100 8:1 /home /home ro - ext4 /dev/sda1 rw",
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "leaked host cgroup mount",
			info:      validMountInfo + "\n109 100 0:26 / /sys/fs/cgroup ro - cgroup2 cgroup2 rw",
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "writable /usr/bin",
			info:      strings.Replace(validMountInfo, "/usr/bin ro,", "/usr/bin rw,", 1),
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "writable /usr/share",
			info:      strings.Replace(validMountInfo, "/usr/share ro,", "/usr/share rw,", 1),
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "writable /usr/include",
			info:      strings.Replace(validMountInfo, "/usr/include ro,", "/usr/include rw,", 1),
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "unexpected /go/pkg/mod mount",
			info:      validMountInfo + "\n113 100 8:1 /srv/mod /go/pkg/mod ro,nosuid,nodev - ext4 /dev/sda1 rw",
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "unexpected /gocache mount",
			info:      validMountInfo + "\n114 100 8:1 /srv/gocache /gocache rw,nosuid,nodev - ext4 /dev/sda1 rw",
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "unexpected /fari-wire mount",
			info:      validMountInfo + "\n115 100 8:1 /srv/fari /fari-wire ro,nosuid,nodev - ext4 /dev/sda1 rw",
			writeDirs: []string{"out", "sub dir"},
		},
		{
			name:      "malformed line",
			info:      validMountInfo + "\ngarbage line",
			writeDirs: []string{"out", "sub dir"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := verifySandboxMountInfo(tc.info, tc.writeDirs); err == nil {
				t.Fatalf("expected mountinfo check to reject %s", tc.name)
			}
		})
	}

	// Verify declared Go cache and FARI_WIRE mounts enforce exact ro/rw access.
	cacheSpec := Spec{
		WriteDirs:       []string{"out", "sub dir"},
		GoModCacheDir:   "/srv/mod",
		GoBuildCacheDir: "/srv/gocache",
		FariWireDir:     "/srv/fari/wire",
	}
	withCaches := validMountInfo +
		"\n113 100 8:1 /srv/mod /go/pkg/mod ro,nosuid,nodev - ext4 /dev/sda1 rw" +
		"\n114 100 8:1 /srv/gocache /gocache rw,nosuid,nodev - ext4 /dev/sda1 rw" +
		"\n115 100 8:1 /srv/fari/wire /fari-wire ro,nosuid,nodev - ext4 /dev/sda1 rw"
	if err := verifySandboxMountInfoForSpec(withCaches, cacheSpec); err != nil {
		t.Fatalf("valid Go cache and FARI_WIRE mountinfo rejected: %v", err)
	}
	if err := verifySandboxMountInfoForSpec(strings.Replace(withCaches, "/go/pkg/mod ro,", "/go/pkg/mod rw,", 1), cacheSpec); err == nil {
		t.Fatal("expected writable /go/pkg/mod to be rejected")
	}
	if err := verifySandboxMountInfoForSpec(strings.Replace(withCaches, "/gocache rw,", "/gocache ro,", 1), cacheSpec); err == nil {
		t.Fatal("expected read-only /gocache to be rejected")
	}
	if err := verifySandboxMountInfoForSpec(strings.Replace(withCaches, "/fari-wire ro,", "/fari-wire rw,", 1), cacheSpec); err == nil {
		t.Fatal("expected writable /fari-wire to be rejected")
	}
	if err := verifySandboxMountInfoForSpec(validMountInfo, cacheSpec); err == nil {
		t.Fatal("expected missing declared cache/wire mounts to be rejected")
	}
}

func TestSystemdShowAndCgroupParsing(t *testing.T) {
	tests := []struct {
		name     string
		out      string
		wantErr  bool
		inactive bool
	}{
		{
			name:     "not-found dead",
			out:      "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=0\nExecMainPID=0\n",
			inactive: true,
		},
		{
			name:     "loaded inactive dead",
			out:      "LoadState=loaded\nActiveState=inactive\nSubState=dead\nControlGroup=/user.slice/u.service\nMainPID=0\n",
			inactive: true,
		},
		{
			name:     "loaded failed",
			out:      "LoadState=loaded\nActiveState=failed\nSubState=failed\nControlGroup=\nMainPID=0\n",
			inactive: true,
		},
		{
			name:     "loaded active running",
			out:      "LoadState=loaded\nActiveState=active\nSubState=running\nControlGroup=/user.slice/u.service\nMainPID=42\n",
			inactive: false,
		},
		{
			name:     "deactivating stop-sigkill",
			out:      "LoadState=loaded\nActiveState=deactivating\nSubState=stop-sigkill\nControlGroup=/user.slice/u.service\nMainPID=0\n",
			inactive: false,
		},
		{
			name:     "inactive but nonzero MainPID",
			out:      "LoadState=loaded\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=99\n",
			inactive: false,
		},
		{
			name:    "omitted MainPID",
			out:     "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\n",
			wantErr: true,
		},
		{
			name:    "omitted SubState",
			out:     "LoadState=not-found\nActiveState=inactive\nControlGroup=\nMainPID=0\n",
			wantErr: true,
		},
		{
			name:    "omitted ControlGroup",
			out:     "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n",
			wantErr: true,
		},
		{
			name:    "invalid MainPID",
			out:     "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=abc\n",
			wantErr: true,
		},
		{
			name:    "empty output",
			out:     "",
			wantErr: true,
		},
		{
			name:    "malformed line",
			out:     "LoadState=loaded\nnot-a-kv-line\n",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := parseSystemdShow(tc.out)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected parse error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected parse error: %v", err)
			}
			if got := systemdUnitInactive(st); got != tc.inactive {
				t.Fatalf("systemdUnitInactive = %v, want %v", got, tc.inactive)
			}
		})
	}

	if !cgroupEmpty("populated 0\nfrozen 0\n", "") {
		t.Fatal("expected empty cgroup to report empty")
	}
	if cgroupEmpty("populated 1\nfrozen 0\n", "") {
		t.Fatal("populated 1 must not be empty")
	}
	if cgroupEmpty("populated 0\n", "1234\n") {
		t.Fatal("non-empty cgroup.procs must not be empty")
	}
	if cgroupEmpty("", "") {
		t.Fatal("missing populated 0 line must fail closed")
	}
	if errors.Is(os.ErrNotExist, nil) {
		t.Fatal("sanity")
	}
}
