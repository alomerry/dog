package dog

import (
	"bytes"
	"io"
	"net/http"

	"github.com/alomerry/dog/sdk/internal/buffer"
)

// bufferedTransport 包装 OTLP exporter 的 HTTP 传输：
//   - 网络错误 / 5xx / 429 / 408：请求体落盘缓冲，并向 exporter 返回合成 200，
//     由缓冲后台任务统一补传（重试权收归缓冲器，避免 exporter 重试导致重复）；
//   - 其他 4xx：原样透传（数据本身有问题，缓冲也不会成功）；
//   - 2xx：原样透传。
type bufferedTransport struct {
	base http.RoundTripper
	buf  *buffer.Buffer
}

func (t *bufferedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil {
		return t.base.RoundTrip(req)
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	_ = req.Body.Close()

	retry := req.Clone(req.Context())
	retry.Body = io.NopCloser(bytes.NewReader(body))
	retry.ContentLength = int64(len(body))
	resp, err := t.base.RoundTrip(retry)
	if err == nil && resp.StatusCode < 400 {
		return resp, nil
	}
	if err == nil && resp.StatusCode >= 400 &&
		resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusRequestTimeout {
		// 4xx（除 429/408——限流与请求超时可重试）属于不可恢复错误，透传。
		return resp, nil
	}

	// 失败批次落盘，等待后台补传。
	if serr := t.buf.Save(body); serr != nil {
		// 落盘失败：若已有响应必须排空并关闭，避免连接泄漏（P3-2）。
		if resp != nil && resp.Body != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		return resp, serr
	}
	if err != nil {
		// 网络不可达：返回合成 200，exporter 视为成功。
		return syntheticOK(req), nil
	}
	// 5xx / 429：同样返回合成 200，防止 exporter 二次重试。
	if resp.Body != nil {
		_ = resp.Body.Close()
	}
	return syntheticOK(req), nil
}

func syntheticOK(req *http.Request) *http.Response {
	return &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Proto:         req.Proto,
		ProtoMajor:    req.ProtoMajor,
		ProtoMinor:    req.ProtoMinor,
		Header:        http.Header{"Content-Type": []string{"application/x-protobuf"}},
		Body:          io.NopCloser(bytes.NewReader(nil)),
		ContentLength: 0,
		Request:       req,
	}
}
