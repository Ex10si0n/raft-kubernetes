// support for generic remote interaction over sockets
// including a socket wrapper that can drop and/or delay messages arbitrarily
// works with any* objects that can be gob-encoded for serialization
//
// the LeakySocket wrapper for net.Conn is provided in its entirety, and should
// not be changed, though you may extend it with additional helper functions as
// desired.  it is used directly by the test code.
//
// the RemoteError type is also provided in its entirety, and should not
// be changed.
//
// suggested RequestMsg and ReplyMsg types are included to get you started,
// but they are only used internally to the remote library, so you can use
// something else if you prefer
//
// the CalleeStub type represents the callee that manages remote objects, invokes
// calls from callers, and returns suitable results and/or remote errors
//
// the CallerStubCreator converts a struct of function declarations into a functional
// caller stub by using reflection to populate the function definitions.
//
// USAGE:
// the desired usage of this library is as follows (not showing all error-checking
// for clarity and brevity):
//
//  example ServiceInterface known to both caller and callee, defined as
//  type ServiceInterface struct {
//      ExampleMethod func(int, int) (int, remote.RemoteError)
//  }
//
//  1. callee program calls NewCalleeStub with interface and connection details, e.g.,
//     inst := &ServiceInstance{}
//     callee, err := remote.NewCalleeStub(&ServiceInterface{}, inst, "147.36.147.36:9999", true, true)
//
//  2. caller program calls CallerStubCreator, e.g.,
//     caller := &ServiceInterface{}
//     err := remote.CallerStubCreator(caller, "147.36.147.36:9999", true, true)
//
//  3. caller makes calls, e.g.,
//     n, r := caller.ExampleMethod(42, 14736)
//

package remote

import (
	"bytes"
	"encoding/gob"
	"errors"
	"io"
	"math/rand"
	"net"
	"reflect"
	"sync"
	"time"
)

// LeakySocket

// LeakySocket is a wrapper for a net.Conn connection that emulates
// transmission delays and random packet loss. it has its own send
// and receive functions that together mimic an unreliable connection
// that can be customized to stress-test remote service interactions.
type LeakySocket struct {
	s         net.Conn
	isLossy   bool
	lossRate  float32
	isDelayed bool
	msTimeout int
	usTimeout int
	msDelay   int
	usDelay   int
}

// NewLeakySocket builder for a LeakySocket given a normal socket and indicators
// of whether the connection should experience loss and delay.
// uses default loss and delay values that can be changed using setters.
func NewLeakySocket(conn net.Conn, lossy bool, delayed bool) *LeakySocket {
	return &LeakySocket{
		s:         conn,
		isLossy:   lossy,
		lossRate:  0.05,
		isDelayed: delayed,
		msTimeout: 500,
		usTimeout: 0,
		msDelay:   2,
		usDelay:   0,
	}
}

// Send sends a byte-string over the socket mimicking unreliability.
// delay is emulated using time.Sleep, packet loss is emulated using RNG
// coupled with time.Sleep to emulate a timeout
func (ls *LeakySocket) Send(obj []byte) (bool, error) {
	if obj == nil {
		return true, nil
	}

	if ls.s != nil {
		rand.New(rand.NewSource(time.Now().UnixNano()))
		if ls.isLossy && rand.Float32() < ls.lossRate {
			time.Sleep(time.Duration(ls.msTimeout)*time.Millisecond + time.Duration(ls.usTimeout)*time.Microsecond)
			return false, nil
		} else {
			if ls.isDelayed {
				time.Sleep(time.Duration(ls.msDelay)*time.Millisecond + time.Duration(ls.usDelay)*time.Microsecond)
			}
			_, err := ls.s.Write(obj)
			if err != nil {
				return false, errors.New("Send Write error: " + err.Error())
			}
			return true, nil
		}
	}
	return false, errors.New("send failed, nil socket")
}

// Recv receives a byte-string over the socket connection.
// no significant change to normal socket receive.
func (ls *LeakySocket) Recv() ([]byte, error) {
	if ls.s != nil {
		buf := make([]byte, 4096)
		n := 0
		var err error
		n, err = ls.s.Read(buf)
		if n > 0 {
			return buf[:n], nil
		}
		if err != nil {
			if err != io.EOF {
				return nil, errors.New("Recv Read error: " + err.Error())
			}
		}
	}
	return nil, errors.New("recv failed, nil socket")
}

// SetDelay enable/disable emulated transmission delay and/or change the delay parameter
func (ls *LeakySocket) SetDelay(delayed bool, ms int, us int) {
	ls.isDelayed = delayed
	ls.msDelay = ms
	ls.usDelay = us
}

// SetTimeout change the emulated timeout period used with packet loss
func (ls *LeakySocket) SetTimeout(ms int, us int) {
	ls.msTimeout = ms
	ls.usTimeout = us
}

// SetLossRate enable/disable emulated packet loss and/or change the loss rate
func (ls *LeakySocket) SetLossRate(lossy bool, rate float32) {
	ls.isLossy = lossy
	ls.lossRate = rate
}

// Close closes the socket (can also be done on original net.Conn passed to builder)
func (ls *LeakySocket) Close() error {
	return ls.s.Close()
}

// ErrorType -- custom error type for remote methods
type ErrorType int

const (
	ErrorTypeNone ErrorType = iota
	ErrorTypeRemote
	ErrorTypeApplication
)

// RemoteError is a custom error type used for this library to identify remote methods.
// it is used by both caller and callee endpoints.
type RemoteError struct {
	Type ErrorType
	Err  string
}

// getter for the error message included inside the custom error type
func (e *RemoteError) Error() string {
	switch e.Type {
	case ErrorTypeRemote:
		return "Remote error: " + e.Err
	case ErrorTypeApplication:
		return "Application error: " + e.Err
	default:
		return e.Err
	}
}

func (e *RemoteError) IsApplicationError() bool {
	return e.Type == ErrorTypeApplication
}

func NewRemoteError(msg string) RemoteError {
	return RemoteError{Type: ErrorTypeRemote, Err: msg}
}

func NewApplicationError(msg string) RemoteError {
	return RemoteError{Type: ErrorTypeApplication, Err: msg}
}

func NoError() RemoteError {
	return RemoteError{Type: ErrorTypeNone, Err: ""}
}

// RequestMsg (this is only a suggestion, can be changed)
//
// RequestMsg represents the request message sent from caller to callee.
// it is used by both endpoints, and uses the reflection package to carry
// arbitrary argument types across the network.
type RequestMsg struct {
	Method string
	Args   []interface{}
}

// ReplyMsg (this is only a suggestion, can be changed)
//
// ReplyMsg represents the reply message sent from callee back to caller
// in response to a RequestMsg. it similarly uses reflection to carry
// arbitrary return types along with a success indicator to tell the caller
// whether the call was correctly handled by the callee. also includes
// a RemoteError to specify details of any encountered failure.
type ReplyMsg struct {
	Success bool
	Reply   []interface{}
	Err     RemoteError
}

// CalleeStub -- stub that receives remote calls and hosts an object/instance
//
// A CalleeStub encapsulates a multithreaded TCP server that manages a single
// remote object on a single TCP port, which is a simplification to ease management
// of remote objects and interaction with callers.  Each CalleeStub is built
// around a single struct of function declarations. All remote calls are
// handled synchronously, meaning the lifetime of a connection is that of a
// single method call.  A CalleeStub can encounter a number of different issues,
// and most of them will result in sending a failure response to the caller,
// including a RemoteError with suitable details.
type CalleeStub struct {
	// populate with needed contents including, but not limited to:
	//  - reflect.Type of the CalleeStub's service interface (struct of Fields)
	//  - reflect.Value of the CalleeStub's service interface
	//  - reflect.Value of the CalleeStub's remote object instance
	//  - status and configuration parameters, as needed
	svcType reflect.Type  // reflect.Type of the CalleeStub's service interface (struct of Fields)
	svcVal  reflect.Value // reflect.Value of the CalleeStub's service interface
	objVal  reflect.Value // reflect.Value of the CalleeStub's remote object instance

	address   string       // address of the CalleeStub's TCP server
	listener  net.Listener // listener of the CalleeStub's TCP server
	lossy     bool         // lossy amount of the CalleeStub's remote object instance
	delayed   bool         // delayed amount of the CalleeStub's remote object instance
	running   bool         // running status of the CalleeStub's TCP server
	callCount int          // callCount of the CalleeStub's TCP server
	mu        sync.Mutex   // mu (mutex) for the CalleeStub's TCP server
}

// Start starts the CalleeStub's TCP server
func (c *CalleeStub) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.running {
		return errors.New("CalleeStub is already running")
	}

	listener, err := net.Listen("tcp", c.address)
	if err != nil {
		return errors.New("CalleeStub failed to start: " + err.Error())
	}

	c.listener = listener
	c.running = true

	go c.acceptLoop() // continuously to accept and handle connections
	return nil
}

// acceptLoop continuously accepts and handles connections
func (c *CalleeStub) acceptLoop() {
	for {
		conn, err := c.listener.Accept()
		if err != nil {
			c.mu.Lock()
			if !c.running {
				c.mu.Unlock()
				break
			}
			c.mu.Unlock()
			continue
		}
		go c.handleConnection(conn)
	}
}

// handleConnection handles a single connection
func (c *CalleeStub) handleConnection(conn net.Conn) {
	defer func(conn net.Conn) {
		_ = conn.Close()
	}(conn)
	socket := NewLeakySocket(conn, c.lossy, c.delayed)
	data, err := socket.Recv()
	if err != nil {
		return
	}

	// decode the received byte-string according to the expected return types
	var requestMsg RequestMsg
	decoder := gob.NewDecoder(bytes.NewReader(data))
	err = decoder.Decode(&requestMsg)
	if err != nil {
		return
	}

	// look up the method by name in the callee's object instance
	method := c.objVal.MethodByName(requestMsg.Method)
	if !method.IsValid() {
		return
	}

	// verification
	methodType := method.Type()
	numArgs := methodType.NumIn()
	if numArgs != len(requestMsg.Args) {
		return
	}
	callArgs := make([]reflect.Value, numArgs)
	for i := 0; i < numArgs; i++ {
		argInterface := requestMsg.Args[i]
		argVal := reflect.ValueOf(argInterface)
		if !argVal.Type().ConvertibleTo(methodType.In(i)) {
			return
		}
		callArgs[i] = argVal.Convert(methodType.In(i))
	}

	// call the method with the given arguments
	var results []reflect.Value
	if r := recover(); r != nil {
		_ = []reflect.Value{reflect.ValueOf(RemoteError{Err: r.(error).Error()})}
	}
	results = method.Call(callArgs)

	convertedResults := make([]interface{}, len(results))
	for i, resVal := range results {
		convertedResults[i] = resVal.Interface()
	}

	// reply to the caller
	replyMsg := ReplyMsg{
		Success: true,
		Reply:   convertedResults,
		Err:     RemoteError{},
	}

	var buffer bytes.Buffer
	encoder := gob.NewEncoder(&buffer)
	err = encoder.Encode(replyMsg)
	if err != nil {
		return
	}

	_, err = socket.Send(buffer.Bytes())
	if err != nil {
		return
	}

	c.mu.Lock()
	c.callCount++
	c.mu.Unlock()
}

// Stop stops the CalleeStub's TCP server
func (c *CalleeStub) Stop() error {
	if !c.running {
		return errors.New("CalleeStub is not running")
	}
	c.running = false
	if c.listener != nil {
		err := c.listener.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

// IsRunning returns the running status of the CalleeStub's TCP server
func (c *CalleeStub) IsRunning() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}

// GetCallCount returns the callCount of the CalleeStub's TCP server
func (c *CalleeStub) GetCallCount() int {
	return c.callCount
}

// Callee defines the minimum contract our
// CalleeStub implementation must satisfy.
type Callee interface {
	Start() error      // start a TCP server, then return
	Stop() error       // close the TCP server, then return
	IsRunning() bool   // is the TCP server running?
	GetCallCount() int // how many calls has the TCP server handled (across restarts)?
}

// NewCalleeStub build a new CalleeStub instance around a given struct of supported functions,
// a local instance of a corresponding object that supports these functions,
// and arguments to support creation and use of LeakySocket-wrapped connections.
// performs the following:
// -- returns a local error if function struct or object is nil
// -- returns a local error if any function in the struct is not a remote function
// -- if neither error, creates and populates a CalleeStub and returns a pointer
func NewCalleeStub(sv interface{}, sobj interface{}, address string, lossy bool, delayed bool) (Callee, error) {
	// if sv is a pointer to a struct with function declarations,
	if sv == nil || sobj == nil {
		return nil, errors.New("NewCalleeStub failed, nil function struct or object")
	}
	registerServiceTypes(sv)

	serviceType := reflect.TypeOf(sv)
	if serviceType.Kind() != reflect.Ptr || serviceType.Elem().Kind() != reflect.Struct {
		return nil, errors.New("NewCalleeStub failed, service interface is not a pointer to a struct")
	}

	// if ifc is a pointer to a struct with function declarations,
	// then reflect.TypeOf(ifc).Elem() is the reflected struct's Type
	serviceValue := reflect.ValueOf(sv)
	if serviceValue.Kind() != reflect.Ptr || serviceValue.Elem().Kind() != reflect.Struct {
		return nil, errors.New("NewCalleeStub failed, function struct is not a pointer to a struct")
	}

	// if sobj is a pointer to an object instance, then
	// reflect.ValueOf(sobj) is the reflected object's Value
	serviceObjectValue := reflect.ValueOf(sobj)
	if serviceObjectValue.Kind() != reflect.Ptr {
		return nil, errors.New("NewCalleeStub failed, object instance is not a pointer")
	}

	// check if all functions in the struct are remote functions
	expectedErrorType := reflect.TypeOf(RemoteError{})
	for i := 0; i < serviceType.Elem().NumField(); i++ {
		field := serviceType.Elem().Field(i)
		if field.Type.Kind() != reflect.Func {
			return nil, errors.New("NewCalleeStub failed, field is not a function")
		}
		if field.Type.NumOut() < 1 {
			return nil, errors.New("NewCalleeStub failed, function has no return value")
		}
		lastReturn := field.Type.Out(field.Type.NumOut() - 1)
		if lastReturn != expectedErrorType {
			return nil, errors.New("NewCalleeStub failed, function does not return RemoteError")
		}
	}

	stub := &CalleeStub{
		svcType: serviceType,
		svcVal:  serviceValue,
		objVal:  serviceObjectValue,
		address: address,
		lossy:   lossy,
		delayed: delayed,
		running: false,
	}
	return stub, nil
}

// CallerStubCreator -- use reflection to populate the interface functions to create the
// caller's stub interface. Only works if all functions are exported. Once created,
// the interface masks remote calls to a CalleeStub that hosts the object instance that
// the functions are invoked on.  The network address of the remote CalleeStub must be
// provided with the stub is created, and it may not change later. Arguments include:
// -- a struct of function declarations to act as the stub's interface
// -- the remote address of the CalleeStub as "<ip-address>:<port-number>"
// -- indicator of whether caller-to-callee channel has emulated packet loss
// -- indicator of whether caller-to-callee channel has emulated propagation delay
// Performs the following:
// -- returns a local error if function struct is nil
// -- returns a local error if any function in the struct is not a remote function
// -- otherwise, uses reflection to access the functions in the given struct and
//
//	populate their function definitions with the required CallerStub functionality
func CallerStubCreator(ifc interface{}, adr string, lossy bool, delayed bool) error {
	// if ifc is a pointer to a struct with function declarations,
	if ifc == nil {
		return errors.New("CallerStubCreator failed, nil function struct")
	}
	registerServiceTypes(ifc)

	interfaceValue := reflect.ValueOf(ifc)
	if interfaceValue.Kind() != reflect.Ptr || interfaceValue.Elem().Kind() != reflect.Struct {
		return errors.New("CallerStubCreator failed, function struct is not a pointer to a struct")
	}
	// then reflect.TypeOf(ifc).Elem() is the reflected struct's reflect.Type
	// and reflect.ValueOf(ifc).Elem() is the reflected struct's reflect.Value
	structValue := interfaceValue.Elem()
	structType := structValue.Type()
	expectedErrorType := reflect.TypeOf(RemoteError{})

	for i := 0; i < structType.NumField(); i++ {
		// validate function with correct signature
		field := structType.Field(i)
		if field.Type.Kind() != reflect.Func {
			return errors.New("CallerStubCreator failed, field is not a function")
		}

		functionType := field.Type
		numOut := functionType.NumOut()
		if numOut < 1 {
			return errors.New("CallerStubCreator failed, function has no return value")
		}
		if functionType.Out(numOut-1) != expectedErrorType {
			return errors.New("CallerStubCreator failed, function does not return RemoteError")
		}

		methodName := field.Name

		function := reflect.MakeFunc(functionType, func(args []reflect.Value) (results []reflect.Value) {
			interfaceArgs := make([]interface{}, len(args))
			for j, arg := range args {
				interfaceArgs[j] = arg.Interface()
			}

			// 1. create a request message populated with the method name and input arguments to send to the CalleeStub
			requestMessage := RequestMsg{
				Method: methodName,
				Args:   interfaceArgs,
			}

			// 2. create a []reflect.Value of correct size to hold the result to be returned back to the program
			res := make([]reflect.Value, numOut)
			for j := 0; j < numOut-1; j++ {
				res[j] = reflect.Zero(functionType.Out(j))
			}
			defaultError := RemoteError{Err: "CallerStubCreator failed, remote error"}
			res[numOut-1] = reflect.ValueOf(defaultError)

			// 4. encode the request message into a byte-string to send over the connection
			var buf bytes.Buffer
			encoder := gob.NewEncoder(&buf)
			err := encoder.Encode(requestMessage)
			if err != nil {
				errorMessage := RemoteError{Err: "Encode failed"}
				res[numOut-1] = reflect.ValueOf(errorMessage)
				return res
			}

			// 5. send the encoded message, noting that the LeakySocket is not guaranteed to succeed depending on the given parameters
			const maxRetries = 5
			var sendSuccess bool
			var sendError error
			var data []byte
			var receiveError error

			// retry for a few times
			for attempt := 0; attempt < maxRetries; attempt++ {
				// 3. reconnect to the CalleeStub's tcp server, and wrap the connection in an appropriate LeakySocket
				// using the parameters given to the CallerStubCreator
				newConn, dialErr := net.Dial("tcp", adr)
				if dialErr != nil {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				newSocket := NewLeakySocket(newConn, lossy, delayed)

				_ = newConn.SetDeadline(time.Now().Add(50 * time.Millisecond))

				// 5.1 Try to send the message
				sendSuccess, sendError = newSocket.Send(buf.Bytes())
				if !sendSuccess || sendError != nil {
					// 5.2 If send failed, wait for a bit and try again
					_ = newSocket.Close()
					time.Sleep(10 * time.Millisecond)
					continue
				}

				// 5.2 Try to receive (`Recv` is blocking)
				data, receiveError = newSocket.Recv()

				// 6. close the connection
				_ = newSocket.Close()

				if receiveError == nil {
					var tempReply ReplyMsg
					decErr := gob.NewDecoder(bytes.NewReader(data)).Decode(&tempReply)
					if decErr == nil && !tempReply.Success {
						break
					}
					if decErr == nil {
						break
					}
					break
				}
				time.Sleep(10 * time.Millisecond)
			}

			if sendError != nil || !sendSuccess || receiveError != nil {
				errorMessage := RemoteError{Err: "Send/Receive failed after retries"}
				res[numOut-1] = reflect.ValueOf(errorMessage)
				return res
			}

			// 7. decode the received byte-string according to the expected return types
			var replyMessage ReplyMsg
			decoder := gob.NewDecoder(bytes.NewReader(data))
			err = decoder.Decode(&replyMessage)
			if err != nil {
				errorMessage := RemoteError{Err: "Decode failed"}
				res[numOut-1] = reflect.ValueOf(errorMessage)
				return res
			}

			// 8. check if the remote call failed
			if !replyMessage.Success {
				res[numOut-1] = reflect.ValueOf(replyMessage.Err)
				return res
			}

			// 9. verify the replay has the correct number of return values
			if len(replyMessage.Reply) != numOut {
				errorMessage := RemoteError{Err: "Reply length mismatch"}
				res[numOut-1] = reflect.ValueOf(errorMessage)
				return res
			}

			// convert the reply values into reflect.Value
			for j := 0; j < numOut; j++ {
				value := reflect.ValueOf(replyMessage.Reply[j])
				if value.Type().AssignableTo(functionType.Out(j)) {
					res[j] = value
				} else if value.Type().ConvertibleTo(functionType.Out(j)) {
					res[j] = value.Convert(functionType.Out(j))
				} else {
					res[numOut-1] = reflect.ValueOf(RemoteError{Err: "Reply type mismatch"})
					return res
				}
			}

			return res
		})
		structValue.Field(i).Set(function)
	}
	return nil
}

// registerServiceTypes dynamically registers common types and
// each type appearing in the service interface's function signatures.
func registerServiceTypes(service interface{}) {
	// Register common types.
	gob.Register(RemoteError{})
	gob.Register(RequestMsg{})
	gob.Register(ReplyMsg{})

	svcType := reflect.TypeOf(service)
	if svcType.Kind() == reflect.Ptr {
		svcType = svcType.Elem()
	}
	for i := 0; i < svcType.NumField(); i++ {
		field := svcType.Field(i)
		if field.Type.Kind() == reflect.Func {
			// Register each input type.
			for j := 0; j < field.Type.NumIn(); j++ {
				t := field.Type.In(j)
				gob.Register(reflect.Zero(t).Interface())
			}
			// Register each output type.
			for j := 0; j < field.Type.NumOut(); j++ {
				t := field.Type.Out(j)
				gob.Register(reflect.Zero(t).Interface())
			}
		}
	}
}
