/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package probe

import (
	crand "crypto/rand"
	"encoding/hex"
	"strings"

	mrand "math/rand/v2"
)

// probeOnePrompt 是探测一的短 prompt（详细设计 5.2）。
const probeOnePrompt = "Say hi."

// probeTwoTokenCount 是探测二输入文本的目标 token 数（详细设计 5.2 的 512 token）。
const probeTwoTokenCount = 512

// probeTwoCorpus 是探测二用的固定语料。每轮从随机位置取 512 个词，
// 最前面再拼 16 字节随机 nonce，保证每轮的输入都不同、也不会命中上一次的 prefix cache。
// 判定只看该 Pod 首次冷 cache 的 TTFT（详细设计 5.2）。
const probeTwoCorpus = `A model server loads weights into device memory before it can answer.
The engine allocates a key value cache for every sequence and keeps it across requests.
A long prompt warms the prefill path while a short prompt measures the decode path.
Scheduling decides which sequence runs next and how many tokens it may produce.
Batching groups sequences so that a single forward pass serves many callers at once.
Prefix caching lets a later request reuse the attention state of an earlier one.
The scheduler prefers to keep the cache full because idle memory does not serve traffic.
Chunked prefill splits a long prompt into pieces so decoding is not blocked for long.
Tensor parallelism splits each layer across several devices of the same node.
Pipeline parallelism splits the layer stack across nodes and passes activations along.
Quantization reduces the number of bits per weight and shrinks the memory footprint.
The engine reports latency metrics for the queue, the prefill step, and the decode step.
A first token that arrives quickly tells the caller that the request was not queued.
A slow first token usually means the prompt is long or the batch is already saturated.
Health checks should ask the server for one token rather than only opening a socket.
The network can refuse a connection while the process is still loading its weights.
A rejected connection is a transport failure and says nothing about the model itself.
A response that arrives too late is a latency failure and the connection was healthy.
A server error tells the caller that the request reached the engine but failed inside.
Operators watch the queue depth because it predicts the next first token delay.
Operators watch the restart count because a crash loop never becomes ready on its own.
A readiness gate keeps a pod out of the service endpoints until a real request passes.
The gate must not be driven by the container state alone because a listener may be late.
The probe runs two requests in sequence so the first one cannot hide a slow prefill.
The second request uses a long input so the measurement is not dominated by one token.
The same pod is probed again after a fixed delay and a failure streak is counted.
A single blip should not flip the gate and a long outage should not stay invisible.
The degrade path falls back to the container state when probing becomes impossible.
The fallback only applies after an earlier success so a cold pod cannot sneak in.
Recovery needs several consecutive successes so the fallback does not toggle quickly.
`

// probeTwoWords 是语料按空白切出来的词表。
var probeTwoWords = strings.Fields(probeTwoCorpus)

// probeTwoText 生成探测二的输入：16 字节随机 nonce 加上一段 512 词的语料。
func probeTwoText() string {
	var nonce [16]byte
	if _, err := crand.Read(nonce[:]); err != nil {
		// crypto/rand 在正常系统上不会失败；兜底只是不让探测卡死。
		for i := range nonce {
			nonce[i] = byte(mrand.IntN(256))
		}
	}

	var b strings.Builder
	b.Grow(len(probeTwoWords)*8 + probeTwoTokenCount*8)
	b.WriteString(hex.EncodeToString(nonce[:]))
	b.WriteByte(' ')

	start := mrand.IntN(len(probeTwoWords))
	for i := 0; i < probeTwoTokenCount; i++ {
		b.WriteString(probeTwoWords[(start+i)%len(probeTwoWords)])
		b.WriteByte(' ')
	}
	return b.String()
}
