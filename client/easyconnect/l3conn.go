package easyconnect

import (
	"errors"
	"io"
	"sync"

	"github.com/mythologyli/zju-connect/log"
)

const maxL3Retries = 5

type L3Conn struct {
	easyConnectClient *Client

	connMu sync.Mutex

	sendConn     io.WriteCloser
	sendLock     sync.Mutex
	sendErrCount int
	dialSend     func() (io.WriteCloser, error)

	recvConn     io.ReadCloser
	recvLock     sync.Mutex
	recvErrCount int
	dialRecv     func() (io.ReadCloser, error)
}

func (c *L3Conn) getSendConn() io.WriteCloser {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	return c.sendConn
}

func (c *L3Conn) setSendConn(conn io.WriteCloser) io.WriteCloser {
	c.connMu.Lock()
	old := c.sendConn
	c.sendConn = conn
	c.connMu.Unlock()
	return old
}

func (c *L3Conn) getRecvConn() io.ReadCloser {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	return c.recvConn
}

func (c *L3Conn) setRecvConn(conn io.ReadCloser) io.ReadCloser {
	c.connMu.Lock()
	old := c.recvConn
	c.recvConn = conn
	c.connMu.Unlock()
	return old
}

func (c *L3Conn) openSendConn() (io.WriteCloser, error) {
	if c.dialSend != nil {
		return c.dialSend()
	}
	return c.easyConnectClient.SendConn()
}

func (c *L3Conn) openRecvConn() (io.ReadCloser, error) {
	if c.dialRecv != nil {
		return c.dialRecv()
	}
	return c.easyConnectClient.RecvConn()
}

// Read tries its best to read from recvConn, reconnecting on transient errors.
// The consecutive error counter resets to 0 after every successful read so
// long-lived sessions survive periodic server-side TCP resets.
func (c *L3Conn) Read(p []byte) (n int, err error) {
	c.recvLock.Lock()
	defer c.recvLock.Unlock()

	if conn := c.getRecvConn(); conn != nil {
		n, err = conn.Read(p)
		if err == nil {
			c.recvErrCount = 0
			return n, nil
		}
	} else {
		err = io.ErrClosedPipe
	}

	for c.recvErrCount < maxL3Retries {
		if errors.Is(err, ErrSangforShutdown) {
			return 0, err
		}

		c.recvErrCount++
		log.Printf("Error occurred while receiving, retrying (%d/%d): %v", c.recvErrCount, maxL3Retries, err)

		if old := c.setRecvConn(nil); old != nil {
			_ = old.Close()
		}

		newConn, dialErr := c.openRecvConn()
		if dialErr != nil {
			if errors.Is(dialErr, ErrSangforShutdown) {
				return 0, dialErr
			}
			err = dialErr
			continue
		}

		c.setRecvConn(newConn)
		n, err = newConn.Read(p)
		if err == nil {
			c.recvErrCount = 0
			return n, nil
		}
	}

	return 0, err
}

// Write tries its best to write to sendConn, reconnecting and re-sending p on
// transient errors. The consecutive error counter resets to 0 after every
// successful write so long-lived sessions survive periodic server-side resets.
func (c *L3Conn) Write(p []byte) (n int, err error) {
	c.sendLock.Lock()
	defer c.sendLock.Unlock()

	if conn := c.getSendConn(); conn != nil {
		n, err = conn.Write(p)
		if err == nil {
			c.sendErrCount = 0
			return n, nil
		}
	} else {
		err = io.ErrClosedPipe
	}

	for c.sendErrCount < maxL3Retries {
		if errors.Is(err, ErrSangforShutdown) {
			return 0, err
		}

		c.sendErrCount++
		log.Printf("Error occurred while sending, retrying (%d/%d): %v", c.sendErrCount, maxL3Retries, err)

		if old := c.setSendConn(nil); old != nil {
			_ = old.Close()
		}

		newConn, dialErr := c.openSendConn()
		if dialErr != nil {
			if errors.Is(dialErr, ErrSangforShutdown) {
				return 0, dialErr
			}
			err = dialErr
			continue
		}

		c.setSendConn(newConn)
		n, err = newConn.Write(p)
		if err == nil {
			c.sendErrCount = 0
			return n, nil
		}
	}

	return 0, err
}

func (c *L3Conn) Close() error {
	c.connMu.Lock()
	sc := c.sendConn
	rc := c.recvConn
	c.connMu.Unlock()

	if sc != nil {
		_ = sc.Close()
	}
	if rc != nil {
		_ = rc.Close()
	}
	return nil
}

func (c *Client) NewL3Conn() (io.ReadWriteCloser, error) {
	conn := &L3Conn{
		easyConnectClient: c,
		sendErrCount:      0,
		recvErrCount:      0,
	}

	var err error
	conn.sendConn, err = c.SendConn()
	if err != nil {
		log.Printf("Error occurred while creating sendConn: %v", err)
		return nil, err
	}

	conn.recvConn, err = c.RecvConn()
	if err != nil {
		log.Printf("Error occurred while creating recvConn: %v", err)
		return nil, err
	}
	return conn, nil
}
