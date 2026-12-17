// Package redistest serves RESP fixtures on loopback for command tests.
package redistest

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

type Server struct {
	net.Listener
	wg    sync.WaitGroup
	serve func([]string) string
}

func Listen(t *testing.T) *Server {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &Server{Listener: l}
	t.Cleanup(func() { l.Close(); f.wg.Wait() })
	return f
}

func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	cmd := make([]string, n)
	for i := range cmd {
		l, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(strings.TrimSpace(l[1:]))
		if err != nil {
			return nil, err
		}
		data := make([]byte, size+2)
		if _, err = io.ReadFull(r, data); err != nil {
			return nil, err
		}
		cmd[i] = string(data[:size])
	}
	return cmd, nil
}

func (f *Server) Start(serve func([]string) string) {
	f.serve = serve
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		for {
			conn, err := f.Accept()
			if err != nil {
				return
			}
			f.wg.Add(1)
			go func() {
				defer f.wg.Done()
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					cmd, err := readCommand(r)
					if err != nil {
						return
					}
					reply := f.serve(cmd)
					if reply == "" {
						return
					}
					if _, err = io.WriteString(conn, reply); err != nil {
						return
					}
				}
			}()
		}
	}()
}

func Bulk(s string) string        { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }
func Array(args ...string) string { return fmt.Sprintf("*%d\r\n%s", len(args), strings.Join(args, "")) }
func Integer(n int) string        { return fmt.Sprintf(":%d\r\n", n) }
