package main

import "syscall"

func kernelBoot() (string, error) {
	return validKernelBoot(syscall.Sysctl("kern.bootsessionuuid"))
}
