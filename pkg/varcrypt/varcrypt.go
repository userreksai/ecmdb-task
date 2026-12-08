// Package varcrypt 负责执行变量中敏感值（secret=true）的传输加密。
//
// 为什么需要：调度端把执行单元变量组装进任务参数后，会持久化到任务表、经 gRPC 下发执行器、
// 或以 Kafka 消息投递给 Agent。敏感变量如果以明文出现在这些位置，数据库、消息队列的任何读者都能拿到密码。
// 通行做法是"传输与存储加密、执行时才解密"：调度端加密，执行器 / Agent 在启动脚本前解密。
//
// 密钥来自环境变量 ETASK_VARIABLE_KEY（任意字符串，内部取 SHA-256 作为 AES-256 密钥），
// 调度端、执行器、Agent 必须配置相同的值。未配置时调度端保持明文（兼容旧部署）并打印告警；
// 执行端遇到已加密的值却没有密钥时直接报错，避免把密文当作密码传给脚本。
package varcrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

// EnvKey 加密密钥所在的环境变量名
const EnvKey = "ETASK_VARIABLE_KEY"

// prefix 已加密值的前缀，带版本号便于以后更换算法
const prefix = "enc:v1:"

// ErrMissingKey 遇到已加密的变量但未配置密钥
var ErrMissingKey = errors.New("变量已加密，但未配置环境变量 " + EnvKey)

// Variable 与执行器 SDK、调度端的变量结构保持一致
type Variable struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Secret bool   `json:"secret"`
}

var (
	keyOnce sync.Once
	key     []byte
)

func loadKey() []byte {
	keyOnce.Do(func() {
		if raw := strings.TrimSpace(os.Getenv(EnvKey)); raw != "" {
			sum := sha256.Sum256([]byte(raw))
			key = sum[:]
		}
	})
	return key
}

// Enabled 是否配置了加密密钥
func Enabled() bool { return loadKey() != nil }

// IsEncrypted 判断值是否为本包加密后的格式
func IsEncrypted(v string) bool { return strings.HasPrefix(v, prefix) }

// EncryptValue 加密单个值；未配置密钥时原样返回
func EncryptValue(plain string) (string, error) {
	k := loadKey()
	if k == nil || plain == "" || IsEncrypted(plain) {
		return plain, nil
	}
	gcm, err := newGCM(k)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("生成随机数失败: %w", err)
	}
	sealed := gcm.Seal(nonce, nonce, []byte(plain), nil)
	return prefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// DecryptValue 解密单个值；非加密格式原样返回
func DecryptValue(v string) (string, error) {
	if !IsEncrypted(v) {
		return v, nil
	}
	k := loadKey()
	if k == nil {
		return "", ErrMissingKey
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(v, prefix))
	if err != nil {
		return "", fmt.Errorf("变量密文格式错误: %w", err)
	}
	gcm, err := newGCM(k)
	if err != nil {
		return "", err
	}
	if len(raw) < gcm.NonceSize() {
		return "", errors.New("变量密文长度不足")
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], nil)
	if err != nil {
		return "", fmt.Errorf("变量解密失败（各端 %s 是否一致？）: %w", EnvKey, err)
	}
	return string(plain), nil
}

// EncryptSecrets 加密变量列表中 secret=true 的值
func EncryptSecrets(vars []Variable) ([]Variable, error) {
	out := make([]Variable, len(vars))
	for i, v := range vars {
		out[i] = v
		if !v.Secret {
			continue
		}
		enc, err := EncryptValue(v.Value)
		if err != nil {
			return nil, fmt.Errorf("加密变量 %s 失败: %w", v.Key, err)
		}
		out[i].Value = enc
	}
	return out, nil
}

// DecryptJSON 解密变量 JSON 中所有已加密的值，返回明文 JSON 与敏感值列表（用于日志脱敏）。
// 输入为空或不是变量数组时原样返回，不视为错误（兼容非标准参数）。
func DecryptJSON(raw string) (string, []string, error) {
	if strings.TrimSpace(raw) == "" {
		return raw, nil, nil
	}
	var vars []Variable
	if err := json.Unmarshal([]byte(raw), &vars); err != nil {
		return raw, nil, nil
	}
	var secrets []string
	changed := false
	for i := range vars {
		if IsEncrypted(vars[i].Value) {
			plain, err := DecryptValue(vars[i].Value)
			if err != nil {
				return "", nil, fmt.Errorf("变量 %s: %w", vars[i].Key, err)
			}
			vars[i].Value = plain
			vars[i].Secret = true
			changed = true
		}
		if vars[i].Secret && vars[i].Value != "" {
			secrets = append(secrets, vars[i].Value)
		}
	}
	if !changed {
		return raw, secrets, nil
	}
	out, err := json.Marshal(vars)
	if err != nil {
		return "", nil, err
	}
	return string(out), secrets, nil
}

func newGCM(k []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(k)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
