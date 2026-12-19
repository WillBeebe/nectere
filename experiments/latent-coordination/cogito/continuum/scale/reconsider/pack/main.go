// Command pack rounds the original frozen COG1 weights to bfloat16 for
// transport. It preserves the parameter layout and the 32-byte header.
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

const source = "1922eab3578e6cf047da38e87f0c906b39b6363675b370d9b9071f2640ffcde6"

func bf16(v uint32) uint16 {
	if v&0x7f800000 == 0x7f800000 {
		panic("nonfinite weight")
	}
	return uint16((v + 0x7fff + (v>>16)&1) >> 16)
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: pack billion.bin weights.bf16")
	}
	in, err := os.Open(os.Args[1])
	must(err)
	defer in.Close()
	out, err := os.OpenFile(os.Args[2], os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	must(err)
	src, dst := sha256.New(), sha256.New()
	r := io.TeeReader(in, src)
	w := io.MultiWriter(out, dst)
	_, err = io.CopyN(w, r, 32)
	must(err)
	buf := make([]byte, 4<<20)
	for {
		n, e := io.ReadFull(r, buf)
		if e != nil && e != io.EOF && e != io.ErrUnexpectedEOF {
			panic(e)
		}
		if n%4 != 0 {
			panic("partial weight")
		}
		for i := 0; i < n; i += 4 {
			binary.LittleEndian.PutUint16(buf[i/2:], bf16(binary.LittleEndian.Uint32(buf[i:])))
		}
		_, err = w.Write(buf[:n/2])
		must(err)
		if e != nil {
			break
		}
	}
	must(out.Close())
	if fmt.Sprintf("%x", src.Sum(nil)) != source {
		panic("wrong checkpoint")
	}
	fmt.Printf("%x  weights.bf16\n", dst.Sum(nil))
}
func must(err error) {
	if err != nil {
		panic(err)
	}
}
