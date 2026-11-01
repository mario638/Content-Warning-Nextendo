package photon

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"math/big"
)

var oakleyPrime768 = mustHex(
	"FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD1" +
		"29024E088A67CC74020BBEA63B139B22514A08798E3404DD" +
		"EF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245" +
		"E485B576625E7EC6F44C42E9A63A3620FFFFFFFFFFFFFFFF")

var oakleyGenerator = big.NewInt(22)

type DHKey struct {
	secret *big.Int
	Public []byte
}

func NewDHKey() (*DHKey, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 160)
	for {
		secret, err := rand.Int(rand.Reader, limit)
		if err != nil {
			return nil, err
		}
		if secret.Sign() == 0 {
			continue
		}
		pub := new(big.Int).Exp(oakleyGenerator, secret, oakleyPrime768)
		return &DHKey{secret: secret, Public: pub.Bytes()}, nil
	}
}

func (k *DHKey) SharedSecretKey(peerPublic []byte) ([]byte, error) {
	peer := new(big.Int).SetBytes(peerPublic)
	if peer.Sign() <= 0 || peer.Cmp(oakleyPrime768) >= 0 {
		return nil, errors.New("invalid DH public key")
	}
	shared := new(big.Int).Exp(peer, k.secret, oakleyPrime768)
	sum := sha256.Sum256(shared.Bytes())
	return sum[:], nil
}

func EncryptPayload(key, plaintext []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	padded := pkcs7Pad(plaintext, block.BlockSize())
	out := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, make([]byte, block.BlockSize())).CryptBlocks(out, padded)
	return out, nil
}

func DecryptPayload(key, ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if len(ciphertext) == 0 || len(ciphertext)%block.BlockSize() != 0 {
		return nil, errors.New("ciphertext is not block aligned")
	}
	out := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, make([]byte, block.BlockSize())).CryptBlocks(out, ciphertext)
	return pkcs7Unpad(out, block.BlockSize())
}

func pkcs7Pad(b []byte, size int) []byte {
	n := size - len(b)%size
	out := make([]byte, len(b)+n)
	copy(out, b)
	for i := len(b); i < len(out); i++ {
		out[i] = byte(n)
	}
	return out
}

func pkcs7Unpad(b []byte, size int) ([]byte, error) {
	if len(b) == 0 || len(b)%size != 0 {
		return nil, errors.New("invalid padding")
	}
	n := int(b[len(b)-1])
	if n == 0 || n > size || n > len(b) {
		return nil, errors.New("invalid padding")
	}
	return b[:len(b)-n], nil
}

func mustHex(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 16)
	if !ok {
		panic("bad hex constant")
	}
	return v
}
