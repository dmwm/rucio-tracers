package main

// endpointConfig - Defines the consumer and producer end points, init and subscribe to end points,
// parse config files. Each tracer has its own config file.
//
// Authors: Yuyi Guo, Valentin Kuznetsov
// Created: Feb 2021

import (
	"encoding/json"
	"io/ioutil"
	"log"
	"time"

	"github.com/go-stomp/stomp/v3"
)

// Configuration stores server configuration parameters and  options
type Configuration struct {
	// Interval of server
	Interval int `json:"interval"`
	// Verbose level for ddebugging
	Verbose int `json:"verbose"`
	// Port  defines http server port number for monitoring metrics.
	Port int `json:"port"`
	// StompURLTest defines StompAMQ URI testbed for consumer and Producer.
	StompURIProducer string `json:"stompURIProducer"`
	// StompURL defines StompAMQ URI for consumer and Producer.
	StompURIConsumer string `json:"stompURIConsumer"`
	// StompLogin defines StompAQM login name.
	StompLogin string `json:"stompLogin"`
	// StompPassword defines StompAQM password.
	StompPassword string `json:"stompPassword"`
	// Producer defines the system whoes data will be used to generate rucio trace, such as wmarchive
	// and cmsswpop
	Producer string `json:"producer"`
	// StompIterations  defines Stomp iterations.
	StompIterations int `json:"stompIterations"`
	// StompSendTimeout defines heartbeat send timeout.
	StompSendTimeout int `json:"stompSendTimeout"`
	// StompRecvTimeout defines heartbeat recv timeout.
	StompRecvTimeout int `json:"stompRecvTimeout"`
	// EndpointConsumer defines StompAMQ endpoint Consumer.
	EndpointConsumer string `json:"endpointConsumer"`
	// EndpointProducer defines StompAMQ endpoint Producer.
	EndpointProducer string `json:"endpointProducer"`
	// ContentType of UDP packet
	ContentType string `json:"contentType"`
	// Protocol network protocol tcp4
	Protocol string `json:"Protocol"`
}

// Config variable represents configuration object
var Config Configuration

// parseConfig is a helper function to parse configuration.
func parseConfig(configFile string) error {
	data, err := ioutil.ReadFile(configFile)
	if err != nil {
		log.Println("Unable to read config file", err)
		return err
	}
	//log.Println(string(data))
	err = json.Unmarshal(data, &Config)
	if err != nil {
		log.Println("Unable to parse config", err)
		return err
	}
	if Config.StompIterations == 0 {
		Config.StompIterations = 3 // number of Stomp attempts
	}
	if Config.ContentType == "" {
		Config.ContentType = "application/json"
	}
	if Config.StompSendTimeout == 0 {
		Config.StompSendTimeout = 5000 // miliseconds
	}
	if Config.StompRecvTimeout == 0 {
		Config.StompRecvTimeout = 5000 // miliseconds
	}
	if Config.Port == 0 {
		Config.Port = 8888 // default HTTP port
	}
	//log.Printf("%v", Config)
	return nil
}

// initStomp creates the stomp manager for one endpoint. It only resolves the
// broker addresses: the producer connects on its first send and each consumer
// listener connects to its own broker.
func initStomp(endpoint string, stompURI string) *StompManager {
	p := StompConfig{
		URI:         stompURI,
		Login:       Config.StompLogin,
		Password:    Config.StompPassword,
		Iterations:  Config.StompIterations,
		SendTimeout: Config.StompSendTimeout,
		RecvTimeout: Config.StompRecvTimeout,
		Endpoint:    endpoint,
		ContentType: Config.ContentType,
		Protocol:    Config.Protocol,
		Verbose:     Config.Verbose,
	}
	stompManager, err := NewStompManager(p)
	if err != nil {
		log.Fatalf("Unable to initialize stomp for %s, error: %v", endpoint, err)
	}
	log.Println(stompManager.String())
	return stompManager
}

// listener is a function to get data from a subsciption and pass the data to a chan
func listener(smgr *StompManager, addr string, ch chan<- *stomp.Message) {
	var conn *stomp.Conn
	var sub *stomp.Subscription
	var err error
	sleep := time.Duration(Config.Interval*1000) * time.Millisecond
	for {
		if conn == nil || sub == nil || !sub.Active() {
			// never use the graceful Disconnect here: it can block forever
			// on a broken connection.
			if conn != nil {
				conn.MustDisconnect()
				conn = nil
			}
			conn, err = smgr.Dial(addr)
			if err != nil {
				conn = nil
				time.Sleep(sleep)
				continue
			}
			sub, err = conn.Subscribe(smgr.Config.Endpoint, stomp.AckAuto)
			if err != nil {
				log.Println("unable to subscribe to: ", smgr.Config.Endpoint, " on ", addr, ". Error message: ", err)
				sub = nil
				time.Sleep(sleep)
				continue
			}
		}
		select {
		case msg, ok := <-sub.C:
			if !ok || msg == nil {
				// subscription channel closed: reconnect on the next loop
				sub = nil
				continue
			}
			if Config.Verbose > 2 {
				log.Printf("********* connection to %s ************\n", addr)
			}
			if msg.Err != nil {
				log.Println("receive error message: ", msg.Err)
			} else {
				ch <- msg
			}
		default:
			time.Sleep(sleep)
		}
	}
}
