package main

import (
	"crypto/subtle"
	"errors"
	"log"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/server"
)

const envEventumInProcess = "NECTERE_EVENTUM_INPROCESS"

// supervisorInProcessFromEnv reports whether Eventum runs in-process (default true).
// Only explicit NECTERE_EVENTUM_INPROCESS=false disables in-process mode; otherwise
// external supervisor access stays strictly read-only under the single-writer guard.
func supervisorInProcessFromEnv() bool {
	v := strings.TrimSpace(os.Getenv(envEventumInProcess))
	if strings.EqualFold(v, "false") || v == "0" {
		return false
	}
	return true
}

func supervisorReviewPortPrincipals(inProcess bool) map[string][]string {
	if inProcess {
		return map[string][]string{
			defaultEventumReviewPrincipal:      {"*"},
			server.PrincipalEventumdSupervisor: {"*"},
			"local-operator":                   {"*"},
		}
	}
	return map[string][]string{
		server.PrincipalEventumdSupervisor: {"*"},
		"local-operator":                   {"*"},
	}
}

func newDagRunnerSupervisor(pluginDataDir, adminToken string) (*server.Supervisor, bool, map[string][]string, error) {
	inProcess := supervisorInProcessFromEnv()
	sup, err := server.NewSupervisor(pluginDataDir, inProcess)
	if err != nil {
		return nil, inProcess, nil, err
	}
	if adminToken != "" && subtle.ConstantTimeCompare([]byte(sup.CurrentToken()), []byte(adminToken)) == 1 {
		return nil, inProcess, nil, errors.New("supervisor token must not collide with daemon admin token")
	}
	return sup, inProcess, supervisorReviewPortPrincipals(inProcess), nil
}

func dagRunnerSupervisorSIGHUPCallback(sup *server.Supervisor, adminToken string) func() {
	return func() {
		if sup == nil {
			return
		}
		if err := sup.Reload(); err != nil {
			log.Printf("[dag-runner] sighup_supervisor_reload_failed err=%v", err)
			return
		}
		if adminToken != "" && subtle.ConstantTimeCompare([]byte(sup.CurrentToken()), []byte(adminToken)) == 1 {
			log.Printf("[dag-runner] sighup_supervisor_reload_rejected reason=admin_collision")
			return
		}
		log.Printf("[dag-runner] sighup_supervisor_reloaded in_process=%v", sup.InProcess())
	}
}
