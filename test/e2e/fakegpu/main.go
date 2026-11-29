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

// fakegpu 是一个只做设备注册的 kubelet Device Plugin。
//
// 为什么需要它：这个 operator 的容量计算把 nvidia.com/gpu 当成卡位
// （capacity.Plan 里 physicalCards = allocatable / multiplier），节点不广播这个
// 扩展资源时，副本会被判「容量不足」而根本走不到建 Pod。开发机上没有能用的
// NVIDIA 设备插件，所以这里按 kubelet 的 Device Plugin 协议注册 COUNT 个假设备：
// 调度器按资源名记账，容器真正跑起来时并不访问任何 GPU。
//
// 它只做两件事：向 kubelet 注册，然后在 ListAndWatch 里报出 COUNT 个 Healthy 设备。
// Allocate 返回空响应，不注入任何环境变量和挂载。
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

const (
	// resourceName 要和 operator 的 v1alpha1.ResourceNvidiaGPU 一致。
	resourceName = "nvidia.com/gpu"
	socketName   = "fake-gpu.sock"
	// pluginDir 是 kubelet 约定的 device plugin socket 目录，DaemonSet 里 hostPath 挂进来。
	pluginDir = "/var/lib/kubelet/device-plugins"
)

func main() {
	count := 4
	if v := os.Getenv("FAKE_GPU_COUNT"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			log.Fatalf("FAKE_GPU_COUNT=%q 不是正整数", v)
		}
		count = n
	}

	socketPath := filepath.Join(pluginDir, socketName)
	// 上次异常退出留下的 socket 会让 Listen 失败，先删掉。
	_ = os.Remove(socketPath)

	lis, err := net.Listen("unix", socketPath)
	if err != nil {
		log.Fatalf("监听 %s 失败: %v", socketPath, err)
	}
	srv := grpc.NewServer()
	pluginapi.RegisterDevicePluginServer(srv, &plugin{count: count})
	go func() {
		if err := srv.Serve(lis); err != nil {
			log.Fatalf("gRPC 服务退出: %v", err)
		}
	}()

	log.Printf("fakegpu 已监听 %s，准备注册 %d 个 %s", socketPath, count, resourceName)
	if err := register(socketName, count); err != nil {
		log.Fatalf("注册失败: %v", err)
	}
	log.Printf("fakegpu 注册成功：%s=%d", resourceName, count)

	select {}
}

// register 反复尝试向 kubelet 注册，直到成功。
//
// kubelet 重启后所有插件都要重新注册，所以真实插件通常 watch kubelet.sock 的变化。
// 这里是 e2e 用的，kubelet 不会中途重启，重试几次就够了。
func register(endpoint string, count int) error {
	kubeletSocket := filepath.Join(pluginDir, "kubelet.sock")
	var lastErr error
	for i := 0; i < 30; i++ {
		conn, err := grpc.NewClient("unix://"+kubeletSocket,
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			lastErr = err
			time.Sleep(time.Second)
			continue
		}
		client := pluginapi.NewRegistrationClient(conn)
		_, err = client.Register(context.Background(), &pluginapi.RegisterRequest{
			Version:      pluginapi.Version,
			Endpoint:     endpoint,
			ResourceName: resourceName,
			Options:      &pluginapi.DevicePluginOptions{},
		})
		_ = conn.Close()
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(time.Second)
	}
	return fmt.Errorf("重试 30 次仍未注册成功: %w", lastErr)
}

// plugin 实现 DevicePluginServer，只需要 ListAndWatch 和 Allocate。
type plugin struct {
	pluginapi.UnimplementedDevicePluginServer
	count int
}

func (p *plugin) GetDevicePluginOptions(context.Context, *pluginapi.Empty) (*pluginapi.DevicePluginOptions, error) {
	return &pluginapi.DevicePluginOptions{}, nil
}

// ListAndWatch 只在建立连接时发一次全量设备，之后保持流不关。
// 真实插件在这里持续上报健康状态；假设备不会坏，所以发完就等上下文结束。
func (p *plugin) ListAndWatch(_ *pluginapi.Empty, stream pluginapi.DevicePlugin_ListAndWatchServer) error {
	devices := make([]*pluginapi.Device, 0, p.count)
	for i := 0; i < p.count; i++ {
		devices = append(devices, &pluginapi.Device{
			ID:     fmt.Sprintf("fake-gpu-%d", i),
			Health: pluginapi.Healthy,
		})
	}
	if err := stream.Send(&pluginapi.ListAndWatchResponse{Devices: devices}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// Allocate 返回空的容器响应：不注入环境变量、不挂设备节点。
// 容器只要能起来就行，里面的假模型服务并不碰 GPU。
func (p *plugin) Allocate(_ context.Context, req *pluginapi.AllocateRequest) (*pluginapi.AllocateResponse, error) {
	resp := &pluginapi.AllocateResponse{}
	for range req.ContainerRequests {
		resp.ContainerResponses = append(resp.ContainerResponses, &pluginapi.ContainerAllocateResponse{})
	}
	return resp, nil
}
