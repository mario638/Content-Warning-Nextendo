package photon

import (
	"bytes"
	"testing"
)

func TestDecodeEventDataDictionaryOfTypedEntries(t *testing.T) {
	body := []byte{
		OpRaiseEvent, 3,
		ParamEventCode, typeByte, 202,
		ParamEventData, typeDictionary, typeByte, typeByteArray, 2,
		1, 3, 'a', 'b', 'c',
		2, 2, 'd', 'e',
		ParamReceivers, typeByte, 1,
	}

	req, err := DecodeOperationRequest(body)
	if err != nil {
		t.Fatalf("decode voice raise event: %v", err)
	}
	if req.Code != OpRaiseEvent {
		t.Fatalf("op code = %d, want %d", req.Code, OpRaiseEvent)
	}
	table, ok := req.Params[ParamEventData].(Hashtable)
	if !ok {
		t.Fatalf("event data is %T, want Hashtable", req.Params[ParamEventData])
	}
	if got := table[byte(1)]; !bytes.Equal(got.([]byte), []byte("abc")) {
		t.Fatalf("entry 1 = %#v, want [abc]", got)
	}
	if got := table[byte(2)]; !bytes.Equal(got.([]byte), []byte("de")) {
		t.Fatalf("entry 2 = %#v, want [de]", got)
	}
	if req.Params[ParamReceivers] != byte(1) {
		t.Fatalf("receivers = %#v, want byte(1)", req.Params[ParamReceivers])
	}

	want := body[6:19]
	if raw := req.Raw[ParamEventData]; !bytes.Equal(raw, want) {
		t.Fatalf("raw event data = % x, want % x", raw, want)
	}
}

func TestDecodeEventDataDictionaryOfUntypedValues(t *testing.T) {
	body := []byte{
		OpRaiseEvent, 2,
		ParamEventCode, typeByte, 202,
		ParamEventData, typeDictionary, typeString, typeUnknown, 1,
		2, 'o', 'k',
		typeInt1, 7,
	}

	req, err := DecodeOperationRequest(body)
	if err != nil {
		t.Fatalf("decode raise event with object dictionary: %v", err)
	}
	table, ok := req.Params[ParamEventData].(Hashtable)
	if !ok {
		t.Fatalf("event data is %T, want Hashtable", req.Params[ParamEventData])
	}
	if table["ok"] != int32(7) {
		t.Fatalf("entry ok = %#v, want int32(7)", table["ok"])
	}
}
