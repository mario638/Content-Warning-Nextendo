package photon

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
)

const (
	typeUnknown        byte = 0
	typeBoolean        byte = 2
	typeByte           byte = 3
	typeShort          byte = 4
	typeFloat          byte = 5
	typeDouble         byte = 6
	typeString         byte = 7
	typeNull           byte = 8
	typeCompressedInt  byte = 9
	typeCompressedLong byte = 10
	typeInt1           byte = 11
	typeInt1Negative   byte = 12
	typeInt2           byte = 13
	typeInt2Negative   byte = 14
	typeLong1          byte = 15
	typeLong1Negative  byte = 16
	typeLong2          byte = 17
	typeLong2Negative  byte = 18
	typeCustom         byte = 19
	typeDictionary     byte = 20
	typeHashtable      byte = 21
	typeObjectArray    byte = 23
	typeOpRequest      byte = 24
	typeOpResponse     byte = 25
	typeEventData      byte = 26
	typeBooleanFalse   byte = 27
	typeBooleanTrue    byte = 28
	typeShortZero      byte = 29
	typeIntZero        byte = 30
	typeLongZero       byte = 31
	typeFloatZero      byte = 32
	typeDoubleZero     byte = 33
	typeByteZero       byte = 34
	typeArray          byte = 64
	typeBooleanArray   byte = 66
	typeByteArray      byte = 67
	typeShortArray     byte = 68
	typeFloatArray     byte = 69
	typeDoubleArray    byte = 70
	typeStringArray    byte = 71
	typeIntArray       byte = 73
	typeLongArray      byte = 74
	typeCustomTypeArr  byte = 83
	typeDictionaryArr  byte = 84
	typeHashtableArr   byte = 85

	typeCustomSlim byte = 128
)

type Param struct {
	Key   byte
	Value any
	Raw   []byte
}

type CustomType struct {
	Sub  byte
	Data []byte
}

type Int32Array []int32

type Hashtable map[any]any

func EncodeOperationRequest(op byte, params []Param) []byte {
	var buf bytes.Buffer
	buf.WriteByte(op)
	writeParams(&buf, params)
	return buf.Bytes()
}

func EncodeEvent(code byte, sender int32, params []Param) []byte {
	var buf bytes.Buffer
	buf.WriteByte(code)
	all := append([]Param{{Key: senderKey, Value: sender}}, params...)
	writeParams(&buf, all)
	return buf.Bytes()
}

const senderKey byte = 254

func EncodeOperationResponse(op byte, returnCode int16, debug string, params []Param) []byte {
	var buf bytes.Buffer
	buf.WriteByte(op)
	binary.Write(&buf, binary.LittleEndian, returnCode)
	if debug == "" {
		buf.WriteByte(typeNull)
	} else {
		buf.WriteByte(typeString)
		writeStringBody(&buf, debug)
	}
	writeParams(&buf, params)
	return buf.Bytes()
}

func writeParams(buf *bytes.Buffer, params []Param) {
	buf.WriteByte(byte(len(params)))
	for _, p := range params {
		buf.WriteByte(p.Key)
		if len(p.Raw) > 0 {
			buf.Write(p.Raw)
			continue
		}
		writeValue(buf, p.Value, true)
	}
}

func writeValue(buf *bytes.Buffer, v any, withType bool) {
	switch val := v.(type) {
	case nil:
		if withType {
			buf.WriteByte(typeNull)
		}
	case string:
		if withType {
			buf.WriteByte(typeString)
		}
		writeStringBody(buf, val)
	case []byte:
		if withType {
			buf.WriteByte(typeByteArray)
		}
		writeVarint(buf, uint64(len(val)))
		buf.Write(val)
	case []string:
		if withType {
			buf.WriteByte(typeStringArray)
		}
		writeVarint(buf, uint64(len(val)))
		for _, s := range val {
			writeStringBody(buf, s)
		}
	case Int32Array:
		if withType {
			buf.WriteByte(typeIntArray)
		}
		writeVarint(buf, uint64(len(val)))
		for _, n := range val {
			writeInt32(buf, n, false)
		}
	case CustomType:
		if withType {
			buf.WriteByte(typeCustom)
			buf.WriteByte(val.Sub)
		}
		writeVarint(buf, uint64(len(val.Data)))
		buf.Write(val.Data)
	case map[string]any:
		writeHashtableEntries(buf, len(val), withType, func(buf *bytes.Buffer) {
			for k, item := range val {
				writeValue(buf, k, true)
				writeValue(buf, item, true)
			}
		})
	case Hashtable:
		writeHashtableEntries(buf, len(val), withType, func(buf *bytes.Buffer) {
			for k, item := range val {
				writeValue(buf, k, true)
				writeValue(buf, item, true)
			}
		})
	case map[byte]any:
		writeHashtableEntries(buf, len(val), withType, func(buf *bytes.Buffer) {
			for k, item := range val {
				writeValue(buf, k, true)
				writeValue(buf, item, true)
			}
		})
	case map[int32]any:
		writeHashtableEntries(buf, len(val), withType, func(buf *bytes.Buffer) {
			for k, item := range val {
				writeValue(buf, k, true)
				writeValue(buf, item, true)
			}
		})
	case []any:
		if withType {
			buf.WriteByte(typeObjectArray)
		}
		writeVarint(buf, uint64(len(val)))
		for _, item := range val {
			writeValue(buf, item, true)
		}
	case float32:
		if withType {
			if val == 0 {
				buf.WriteByte(typeFloatZero)
				return
			}
			buf.WriteByte(typeFloat)
		}
		binary.Write(buf, binary.LittleEndian, math.Float32bits(val))
	case float64:
		if withType {
			if val == 0 {
				buf.WriteByte(typeDoubleZero)
				return
			}
			buf.WriteByte(typeDouble)
		}
		binary.Write(buf, binary.LittleEndian, math.Float64bits(val))
	case int64:
		if withType {
			if val == 0 {
				buf.WriteByte(typeLongZero)
				return
			}
			buf.WriteByte(typeCompressedLong)
		}
		writeVarint(buf, uint64(uint64(val<<1)^uint64(val>>63)))
	case bool:
		if withType {
			if val {
				buf.WriteByte(typeBooleanTrue)
			} else {
				buf.WriteByte(typeBooleanFalse)
			}
			return
		}
		if val {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	case byte:
		if withType {
			if val == 0 {
				buf.WriteByte(typeByteZero)
				return
			}
			buf.WriteByte(typeByte)
		}
		buf.WriteByte(val)
	case int16:
		if withType {
			if val == 0 {
				buf.WriteByte(typeShortZero)
				return
			}
			buf.WriteByte(typeShort)
		}
		binary.Write(buf, binary.LittleEndian, val)
	case int:
		writeValue(buf, int32(val), withType)
	case int32:
		writeInt32(buf, val, withType)
	default:
		panic(fmt.Sprintf("protocol18: unsupported value type %T", v))
	}
}

func writeHashtableEntries(buf *bytes.Buffer, count int, withType bool, writeEntries func(*bytes.Buffer)) {
	if withType {
		buf.WriteByte(typeHashtable)
	}
	writeVarint(buf, uint64(count))
	writeEntries(buf)
}

func writeStringBody(buf *bytes.Buffer, s string) {
	writeVarint(buf, uint64(len(s)))
	buf.WriteString(s)
}

func writeInt32(buf *bytes.Buffer, v int32, withType bool) {
	if withType {
		switch {
		case v == 0:
			buf.WriteByte(typeIntZero)
			return
		case v > 0 && v <= 255:
			buf.WriteByte(typeInt1)
			buf.WriteByte(byte(v))
			return
		case v > 0 && v <= 65535:
			buf.WriteByte(typeInt2)
			binary.Write(buf, binary.LittleEndian, uint16(v))
			return
		case v < 0 && v >= -255:
			buf.WriteByte(typeInt1Negative)
			buf.WriteByte(byte(-v))
			return
		case v < 0 && v >= -65535:
			buf.WriteByte(typeInt2Negative)
			binary.Write(buf, binary.LittleEndian, uint16(-v))
			return
		}
		buf.WriteByte(typeCompressedInt)
	}
	writeVarint(buf, uint64(uint32((v<<1)^(v>>31))))
}

func writeVarint(buf *bytes.Buffer, v uint64) {
	for {
		b := byte(v & 0x7F)
		v >>= 7
		if v != 0 {
			buf.WriteByte(b | 0x80)
			continue
		}
		buf.WriteByte(b)
		return
	}
}

func readVarint(b []byte, off *int) (uint64, error) {
	var out uint64
	var shift uint
	for {
		if *off >= len(b) {
			return 0, fmt.Errorf("varint out of bounds")
		}
		c := b[*off]
		*off++
		out |= uint64(c&0x7F) << shift
		if c&0x80 == 0 {
			return out, nil
		}
		shift += 7
		if shift > 63 {
			return 0, fmt.Errorf("varint too long")
		}
	}
}

type OpRequest struct {
	Code   byte
	Params map[byte]any
	Raw    map[byte][]byte
}

type OpResponse struct {
	Code       byte
	ReturnCode int16
	Debug      string
	Params     map[byte]any
}

func DecodeOperationRequest(b []byte) (OpRequest, error) {
	var r OpRequest
	if len(b) < 2 {
		return r, fmt.Errorf("short operation request")
	}
	r.Code = b[0]
	off := 1
	params, raw, err := readParams(b, &off)
	if err != nil {
		return r, fmt.Errorf("%w%s", err, decodeContext(b))
	}
	r.Params = params
	r.Raw = raw
	return r, nil
}

func decodeContext(b []byte) string {
	shown := b
	if len(shown) > 40 {
		shown = shown[:40]
	}
	return fmt.Sprintf(" (op %d, body %d bytes: %s)", b[0], len(b), hex.EncodeToString(shown))
}

func DecodeOperationResponse(b []byte) (OpResponse, error) {
	var r OpResponse
	if len(b) < 4 {
		return r, fmt.Errorf("short operation response")
	}
	r.Code = b[0]
	r.ReturnCode = int16(binary.LittleEndian.Uint16(b[1:3]))
	off := 3
	t := b[off]
	off++
	if t == typeString {
		s, err := readStringBody(b, &off)
		if err != nil {
			return r, err
		}
		r.Debug = s
	} else if t != typeNull {
		return r, fmt.Errorf("unexpected debug marker 0x%02x", t)
	}
	params, _, err := readParams(b, &off)
	if err != nil {
		return r, err
	}
	r.Params = params
	return r, nil
}

func readParams(b []byte, off *int) (map[byte]any, map[byte][]byte, error) {
	if *off >= len(b) {
		return nil, nil, fmt.Errorf("missing parameter count")
	}
	count := int(b[*off])
	*off++
	params := make(map[byte]any, count)
	raw := make(map[byte][]byte, count)
	for i := 0; i < count; i++ {
		if *off >= len(b) {
			return nil, nil, fmt.Errorf("missing parameter key")
		}
		key := b[*off]
		*off++
		start := *off
		v, err := readValue(b, off)
		if err != nil {
			return nil, nil, fmt.Errorf("param %d: %w", key, err)
		}
		params[key] = v
		raw[key] = append([]byte(nil), b[start:*off]...)
	}
	return params, raw, nil
}

func readValue(b []byte, off *int) (any, error) {
	if *off >= len(b) {
		return nil, fmt.Errorf("missing type")
	}
	t := b[*off]
	*off++
	return readTyped(b, off, t)
}

func readTyped(b []byte, off *int, t byte) (any, error) {
	if t >= typeCustomSlim && t <= 228 {
		return readCustomBody(b, off, t-typeCustomSlim)
	}
	switch t {
	case typeNull:
		return nil, nil
	case typeBoolean:
		if *off >= len(b) {
			return nil, fmt.Errorf("bool out of bounds")
		}
		v := b[*off] != 0
		*off++
		return v, nil
	case typeBooleanTrue:
		return true, nil
	case typeBooleanFalse:
		return false, nil
	case typeByte:
		if *off >= len(b) {
			return nil, fmt.Errorf("byte out of bounds")
		}
		v := b[*off]
		*off++
		return v, nil
	case typeByteZero:
		return byte(0), nil
	case typeShort:
		if *off+2 > len(b) {
			return nil, fmt.Errorf("short out of bounds")
		}
		v := int16(binary.LittleEndian.Uint16(b[*off : *off+2]))
		*off += 2
		return v, nil
	case typeShortZero:
		return int16(0), nil
	case typeInt1, typeInt2, typeInt1Negative, typeInt2Negative, typeCompressedInt:
		return readInt32(b, off, t)
	case typeIntZero:
		return int32(0), nil
	case typeString:
		return readStringBody(b, off)
	case typeByteArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		if *off+int(n) > len(b) {
			return nil, fmt.Errorf("byte array out of bounds")
		}
		v := append([]byte(nil), b[*off:*off+int(n)]...)
		*off += int(n)
		return v, nil
	case typeStringArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		out := make([]string, 0, n)
		for i := 0; i < int(n); i++ {
			s, err := readStringBody(b, off)
			if err != nil {
				return nil, err
			}
			out = append(out, s)
		}
		return out, nil
	case typeIntArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		out := make(Int32Array, 0, n)
		for i := 0; i < int(n); i++ {
			v, err := readInt32(b, off, typeCompressedInt)
			if err != nil {
				return nil, err
			}
			out = append(out, v.(int32))
		}
		return out, nil
	case typeCustom:
		if *off >= len(b) {
			return nil, fmt.Errorf("custom type id out of bounds")
		}
		sub := b[*off]
		*off++
		return readCustomBody(b, off, sub)
	case typeBooleanArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		out := make([]any, 0, n)
		packed := (int(n) + 7) / 8
		if *off+packed > len(b) {
			return nil, fmt.Errorf("bool array out of bounds")
		}
		for i := 0; i < int(n); i++ {
			out = append(out, b[*off+i/8]&(1<<(uint(i)%8)) != 0)
		}
		*off += packed
		return out, nil
	case typeShortArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		if *off+2*int(n) > len(b) {
			return nil, fmt.Errorf("short array out of bounds")
		}
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			out = append(out, int16(binary.LittleEndian.Uint16(b[*off+2*i:*off+2*i+2])))
		}
		*off += 2 * int(n)
		return out, nil
	case typeFloatArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		if *off+4*int(n) > len(b) {
			return nil, fmt.Errorf("float array out of bounds")
		}
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			out = append(out, math.Float32frombits(binary.LittleEndian.Uint32(b[*off+4*i:*off+4*i+4])))
		}
		*off += 4 * int(n)
		return out, nil
	case typeDoubleArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		if *off+8*int(n) > len(b) {
			return nil, fmt.Errorf("double array out of bounds")
		}
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			out = append(out, math.Float64frombits(binary.LittleEndian.Uint64(b[*off+8*i:*off+8*i+8])))
		}
		*off += 8 * int(n)
		return out, nil
	case typeLongArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			u, err := readVarint(b, off)
			if err != nil {
				return nil, err
			}
			out = append(out, int64(uint64(u)>>1)^-int64(uint64(u)&1))
		}
		return out, nil
	case typeCustomTypeArr:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		if *off >= len(b) {
			return nil, fmt.Errorf("custom type array id out of bounds")
		}
		sub := b[*off]
		*off++
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			v, err := readCustomBody(b, off, sub)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case typeHashtableArr:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			v, err := readHashtableBody(b, off)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case typeDictionaryArr:
		if *off+2 > len(b) {
			return nil, fmt.Errorf("dictionary array header out of bounds")
		}
		kt, vt := b[*off], b[*off+1]
		*off += 2
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			v, err := readDictionaryEntries(b, off, kt, vt)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case typeDictionary:
		if *off+2 > len(b) {
			return nil, fmt.Errorf("dictionary type header out of bounds")
		}
		kt, vt := b[*off], b[*off+1]
		*off += 2
		return readDictionaryEntries(b, off, kt, vt)
	case typeCompressedLong:
		u, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		return int64(uint64(u)>>1) ^ -int64(uint64(u)&1), nil
	case typeLongZero:
		return int64(0), nil
	case typeHashtable:
		return readHashtableBody(b, off)
	case typeObjectArray, typeArray:
		n, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		out := make([]any, 0, n)
		for i := 0; i < int(n); i++ {
			v, err := readValue(b, off)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case typeFloat:
		if *off+4 > len(b) {
			return nil, fmt.Errorf("float out of bounds")
		}
		v := math.Float32frombits(binary.LittleEndian.Uint32(b[*off : *off+4]))
		*off += 4
		return v, nil
	case typeDouble:
		if *off+8 > len(b) {
			return nil, fmt.Errorf("double out of bounds")
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(b[*off : *off+8]))
		*off += 8
		return v, nil
	case typeFloatZero:
		return float32(0), nil
	case typeDoubleZero:
		return float64(0), nil
	default:
		return nil, fmt.Errorf("unsupported type code 0x%02x", t)
	}
}

func readCustomBody(b []byte, off *int, sub byte) (any, error) {
	n, err := readVarint(b, off)
	if err != nil {
		return nil, err
	}
	if *off+int(n) > len(b) {
		return nil, fmt.Errorf("custom type out of bounds")
	}
	data := append([]byte(nil), b[*off:*off+int(n)]...)
	*off += int(n)
	return CustomType{Sub: sub, Data: data}, nil
}

func readHashtableBody(b []byte, off *int) (any, error) {
	n, err := readVarint(b, off)
	if err != nil {
		return nil, err
	}
	out := make(Hashtable, n)
	for i := 0; i < int(n); i++ {
		k, err := readValue(b, off)
		if err != nil {
			return nil, err
		}
		v, err := readValue(b, off)
		if err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}

func readDictionaryEntries(b []byte, off *int, kt, vt byte) (any, error) {
	n, err := readVarint(b, off)
	if err != nil {
		return nil, err
	}
	out := make(Hashtable, n)
	for i := 0; i < int(n); i++ {
		k, err := readEntry(b, off, kt)
		if err != nil {
			return nil, err
		}
		v, err := readEntry(b, off, vt)
		if err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}

func readEntry(b []byte, off *int, t byte) (any, error) {
	if t == typeUnknown {
		return readValue(b, off)
	}
	return readTyped(b, off, t)
}

func readInt32(b []byte, off *int, t byte) (any, error) {
	switch t {
	case typeInt1, typeInt2, typeInt1Negative, typeInt2Negative:
		var v int32
		switch t {
		case typeInt1:
			if *off+1 > len(b) {
				return nil, fmt.Errorf("int1 out of bounds")
			}
			v = int32(b[*off])
			*off++
		case typeInt2:
			if *off+2 > len(b) {
				return nil, fmt.Errorf("int2 out of bounds")
			}
			v = int32(binary.LittleEndian.Uint16(b[*off : *off+2]))
			*off += 2
		case typeInt1Negative:
			if *off+1 > len(b) {
				return nil, fmt.Errorf("int1- out of bounds")
			}
			v = -int32(b[*off])
			*off++
		case typeInt2Negative:
			if *off+2 > len(b) {
				return nil, fmt.Errorf("int2- out of bounds")
			}
			v = -int32(binary.LittleEndian.Uint16(b[*off : *off+2]))
			*off += 2
		}
		return v, nil
	default:
		u, err := readVarint(b, off)
		if err != nil {
			return nil, err
		}
		v := int32(uint32(u)>>1) ^ -int32(uint32(u)&1)
		return v, nil
	}
}

func readStringBody(b []byte, off *int) (string, error) {
	n, err := readVarint(b, off)
	if err != nil {
		return "", err
	}
	if *off+int(n) > len(b) {
		return "", fmt.Errorf("string out of bounds")
	}
	s := string(b[*off : *off+int(n)])
	*off += int(n)
	return s, nil
}
