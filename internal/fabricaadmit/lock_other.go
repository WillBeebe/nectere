//go:build !unix

package fabricaadmit

import (
	"os"

	"github.com/WillBeebe/fabrica"
)

func lockAdmitFile(*os.File) error   { return fabrica.ErrPersistenceUnsupported }
func unlockAdmitFile(*os.File) error { return fabrica.ErrPersistenceUnsupported }
