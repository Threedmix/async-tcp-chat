package main

import (
	"flag"
	"fmt"
	"log"
	"sync"

	chatpb "github.com/Threedmix/async-tcp-chat/proto"
	"github.com/panjf2000/gnet/v2"
)

type Server struct {
	gnet.BuiltinEventEngine

	clients sync.Map
}

func (s *Server) OnOpen(c gnet.Conn) ([]byte, gnet.Action) {
	s.clients.Store(c, struct{}{})

	return nil, gnet.None
}

func (s *Server) OnClose(c gnet.Conn, err error) gnet.Action {
	s.clients.Delete(c)

	return gnet.None
}

func (s *Server) OnTraffic(c gnet.Conn) gnet.Action {
	for {
		msg, err := chatpb.DecodeMessage(c)
		if err != nil {
			return gnet.Close
		}

		if msg == nil {
			return gnet.None
		}

		frame, err := chatpb.EncodeMessage(msg)
		if err != nil {
			return gnet.Close
		}

		s.broadcast(c, frame)
	}
}

func (s *Server) broadcast(sender gnet.Conn, frame []byte) {
	s.clients.Range(func(key, value any) bool {
		client := key.(gnet.Conn)

		if client != sender {
			if err := client.AsyncWrite(frame, nil); err != nil {
				_ = client.Close()
			}
		}

		return true
	})
}

func main() {
	port := flag.Int("port", 8080, "Server port")
	threads := flag.Int("threads", 4, "Number of event loops")

	flag.Parse()

	if *threads <= 0 {
		log.Fatal("Threads must be greater than zero")
	}

	if *port < 1 || *port > 65535 {
		log.Fatal("Invalid port")
	}

	address := fmt.Sprintf("tcp://0.0.0.0:%d", *port)

	server := &Server{}

	err := gnet.Run(
		server,
		address,
		gnet.WithNumEventLoop(*threads),
		gnet.WithLockOSThread(true),
		gnet.WithReusePort(true),
	)

	if err != nil {
		log.Fatal(err)
	}
}
