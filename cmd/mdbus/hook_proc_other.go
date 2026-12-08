//go:build !unix

package main

import "os/exec"

func configureHookProcessGroup(cmd *exec.Cmd) {
	cmd.WaitDelay = hookWaitDelay
}
