//go:build !unix || aix || illumos || solaris

package replay

func captureRusage() (userUs, sysUs int64, ok bool) {
	return 0, 0, false
}
