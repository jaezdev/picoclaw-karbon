//go:build !linux

package tools

import "os/exec"

func configureInboxCommand(*exec.Cmd) {}
