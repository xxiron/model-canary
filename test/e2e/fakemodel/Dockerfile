# fakemodel 的 e2e 镜像：纯静态 Go 二进制，放 scratch 就够。
#
# 注意 preStop：webhook 只在容器没写 preStop 时注入 /bin/sh -c "sleep 5"，
# scratch 里没有 sh。所以 CR 的模板里显式写了 preStop: ["/fakemodel", "prestop"]，
# 二进制自己处理这个子命令。
FROM scratch
COPY bin/fakemodel /fakemodel
EXPOSE 8000
ENTRYPOINT ["/fakemodel"]
