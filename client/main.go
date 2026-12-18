package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"

	chatpb "github.com/Threedmix/async-tcp-chat/proto"
	"github.com/panjf2000/gnet/v2"
	"google.golang.org/protobuf/proto"
)

type Client struct {
	gnet.BuiltinEventEngine

	name     string
	done     chan struct{}
	incoming chan string
}

func (cl *Client) OnOpen(c gnet.Conn) ([]byte, gnet.Action) {
	go cl.readInput(c)

	return nil, gnet.None
}

func (cl *Client) OnClose(c gnet.Conn, err error) gnet.Action {
	close(cl.done)

	return gnet.None
}

func (cl *Client) OnTraffic(c gnet.Conn) gnet.Action {
	for {
		msg, err := chatpb.DecodeMessage(c)
		if err != nil {
			return gnet.Close
		}

		if msg == nil {
			return gnet.None
		}

		text := fmt.Sprintf(
			"[%s]: %s",
			msg.GetSender(),
			msg.GetText(),
		)

		select {
		case cl.incoming <- text:
		default:
			return gnet.Close
		}
	}
}

func (cl *Client) readInput(c gnet.Conn) {
	scanner := bufio.NewScanner(os.Stdin)

	scanner.Buffer(
		make([]byte, 4096),
		chatpb.MaxMessageSize,
	)

	for scanner.Scan() {
		text := scanner.Text()

		if text == "/exit" {
			break
		}

		if text == "" {
			continue
		}

		msg := &chatpb.ChatMessage{
			Sender: proto.String(cl.name),
			Text:   proto.String(text),
		}

		frame, err := chatpb.EncodeMessage(msg)
		if err != nil {
			log.Println(err)
			continue
		}

		if err := c.AsyncWrite(frame, nil); err != nil {
			break
		}
	}

	_ = c.Close()
}

func main() {
	address := flag.String("addr", "127.0.0.1:8080", "Server address")
	name := flag.String("name", "Anonymous", "Username")

	flag.Parse()

	client := &Client{
		name:     *name,
		done:     make(chan struct{}),
		incoming: make(chan string, 256),
	}

	engine, err := gnet.NewClient(client)
	if err != nil {
		log.Fatal(err)
	}

	if err := engine.Start(); err != nil {
		log.Fatal(err)
	}

	defer engine.Stop()

	_, err = engine.Dial("tcp", *address)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Connected to", *address)
	fmt.Println("Username:", *name)
	fmt.Println("Enter /exit to disconnect")

	for {
		select {
		case text := <-client.incoming:
			fmt.Println(text)

		case <-client.done:
			fmt.Println("Disconnected")
			return
		}
	}
}
