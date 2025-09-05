package main

import (
	"log"
	"net"
)

const PORT = "6969"
const SafeMode=false
func SafeProvider(conn net.Conn) string {
	if SafeMode{
		return "REDACTED"
	} else {	
		return conn.RemoteAddr().String()
	}
}


type Client struct{
	conn net.Conn
	outgoing chan string
}

type MessageType int

const (
	ClientConnected MessageType =iota +1
	NewMessage
	ClientDisconnected
)


type Message struct{
	Type MessageType
	Conn net.Conn
	Text string
}


func server(messages chan Message){
	conns := map[string] net.Conn{}
	for{
		msg := <-messages
		switch msg.Type{
		case ClientConnected:
			log.Printf("Client---- %s ----connected",SafeProvider(msg.Conn))
			conns[msg.Conn.RemoteAddr().String()]=msg.Conn
		case NewMessage:
			log.Printf("Client --%s-- sent message : %s",SafeProvider(msg.Conn),msg.Text)
			for _,conn := range conns{ 
				if conn.RemoteAddr().String() != msg.Conn.RemoteAddr().String(){
					_,err := conn.Write([]byte(msg.Text))
				if err !=nil{
					log.Printf("Could not send data to %s:%s",SafeProvider(conn),err)
				}
			}	
		}
		case ClientDisconnected:
			log.Printf("Client---- %s ----disconnected",SafeProvider(msg.Conn))
			delete(conns,msg.Conn.RemoteAddr().String())
		}
	}
}
func client(conn net.Conn,messages chan Message)  {
	
	buffer := make([]byte,512)
	for{
		n,err := conn.Read(buffer)
		if err !=nil{
			conn.Close()
			 messages <- Message{
			Type: ClientDisconnected,
			Conn: conn,
		 }
			return
		}
		 messages <- Message{
			Type: NewMessage,
			Text: string(buffer[0:n]),
			Conn: conn,
		 }
	}
}

func main()  {
	ln, err := net.Listen("tcp", ":"+PORT)
    if err != nil {
        // handle error
		log.Fatalf("ERROR :could not listen to port %s: %s\n",PORT,err)
    }
	log.Printf("Listening to the Port %s...\n",PORT)
	messages := make(chan Message, 100)
	go server(messages)
    for {
        conn, err := ln.Accept()
        if err != nil {
                // handle error
				log.Printf("Could not connect to the connection : %s \n",err)
        }
		log.Printf("Accepted connection from %s\n",SafeProvider(conn))
		messages <-Message{
			Type: ClientConnected,
			Conn: conn,
		}
        go client(conn,messages)
    }
}