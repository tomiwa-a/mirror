// Package fixtures encodes pgoutput messages for decoder tests.
package fixtures

import (
	"bytes"
	"encoding/binary"
)

type Column struct {
	Name string
	OID  uint32
	Key  bool
}

type Value struct {
	Kind byte
	Text string
}

func Text(s string) Value { return Value{Kind: 't', Text: s} }
func Null() Value         { return Value{Kind: 'n'} }
func Unchanged() Value    { return Value{Kind: 'u'} }

func Begin(finalLSN uint64, xid uint32) []byte {
	var b bytes.Buffer
	b.WriteByte('B')
	writeUint64(&b, finalLSN)
	writeUint64(&b, 0)
	writeUint32(&b, xid)
	return b.Bytes()
}

func Commit(commitLSN, endLSN uint64) []byte {
	var b bytes.Buffer
	b.WriteByte('C')
	b.WriteByte(0)
	writeUint64(&b, commitLSN)
	writeUint64(&b, endLSN)
	writeUint64(&b, 0)
	return b.Bytes()
}

func Relation(id uint32, namespace, name string, columns ...Column) []byte {
	var b bytes.Buffer
	b.WriteByte('R')
	writeUint32(&b, id)
	writeCString(&b, namespace)
	writeCString(&b, name)
	b.WriteByte(0)
	writeUint16(&b, uint16(len(columns)))
	for _, column := range columns {
		var flags byte
		if column.Key {
			flags = 1
		}
		b.WriteByte(flags)
		writeCString(&b, column.Name)
		writeUint32(&b, column.OID)
		writeUint32(&b, 0xFFFFFFFF)
	}
	return b.Bytes()
}

func Insert(id uint32, values ...Value) []byte {
	return row('I', id, 'N', values)
}

func Update(id uint32, values ...Value) []byte {
	return row('U', id, 'N', values)
}

func Delete(id uint32, values ...Value) []byte {
	return row('D', id, 'K', values)
}

func row(kind byte, id uint32, tupleKind byte, values []Value) []byte {
	var b bytes.Buffer
	b.WriteByte(kind)
	writeUint32(&b, id)
	b.WriteByte(tupleKind)
	writeUint16(&b, uint16(len(values)))
	for _, value := range values {
		b.WriteByte(value.Kind)
		if value.Kind == 't' || value.Kind == 'b' {
			writeUint32(&b, uint32(len(value.Text)))
			b.WriteString(value.Text)
		}
	}
	return b.Bytes()
}

func writeCString(b *bytes.Buffer, s string) {
	b.WriteString(s)
	b.WriteByte(0)
}

func writeUint16(b *bytes.Buffer, v uint16) {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], v)
	b.Write(buf[:])
}

func writeUint32(b *bytes.Buffer, v uint32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	b.Write(buf[:])
}

func writeUint64(b *bytes.Buffer, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	b.Write(buf[:])
}
