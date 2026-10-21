// Generated SBE (Simple Binary Encoding) message codec

package codecs

import (
	"io"
)

type Ping struct {
	ControlSessionId int64
}

func (p *Ping) Encode(m *SbeGoMarshaller, w io.Writer, _ bool) error {
	return m.WriteInt64(w, p.ControlSessionId)
}

func (p *Ping) Decode(m *SbeGoMarshaller, r io.Reader, _ uint16, _ uint16, _ bool) error {
	return m.ReadInt64(r, &p.ControlSessionId)
}

func (*Ping) SbeBlockLength() uint16 { return 8 }
func (*Ping) SbeTemplateId() uint16  { return 106 }
func (*Ping) SbeSchemaId() uint16    { return 101 }
func (*Ping) SbeSchemaVersion() uint16 {
	return 13
}

func (*Ping) SbeSemanticType() []byte { return []byte("") }
