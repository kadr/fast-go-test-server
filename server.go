package main

import (
	"context"
	"log"
	"net/http"
	"strings"
	"time"
)

type Response struct {
	error *string
	data  string
}

func chatInfo(w http.ResponseWriter, r *http.Request) {
	userCh := make(chan Response)
	vecCh := make(chan Response)
	permCh := make(chan Response)
	userCtx, userCancel := context.WithTimeout(context.Background(), time.Millisecond*10)
	defer userCancel()
	vecCtx, vecCancel := context.WithTimeout(context.Background(), time.Millisecond*200)
	defer vecCancel()
	permCtx, permCancel := context.WithTimeout(context.Background(), time.Millisecond*50)
	defer permCancel()

	go userService(userCtx, userCh)
	go vectorMemory(vecCtx, vecCh)
	go permissionsService(permCtx, permCh)

	var result []string
	for range 3 {
		select {
		case u := <-userCh:
			if u.error != nil {
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte(*u.error))
				return
			}
			result = append(result, u.data)

		case v := <-vecCh:
			if v.error == nil {
				result = append(result, v.data)
			}

		case p := <-permCh:
			if p.error != nil {
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte(*p.error))
				return
			}
			result = append(result, p.data)
		}
	}
	resp := strings.Join(result, "\n")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(resp))
}

func main() {
	// UserService (getUser): Критичный. Отвечает быстро (10ms). Если упал — 500 ошибка.

	// VectorMemory (getContext): Тяжелый, нестабильный. Может отвечать 100ms, может 3 секунды, может упасть. Не критичный (если не ответил/упал — отдаем ответ без него).

	// PermissionsService (checkAccess): Критичный. Отвечает 50ms.
	mux := http.NewServeMux()
	mux.HandleFunc("/chat-info", chatInfo)

	server := &http.Server{
		Addr:              ":8081",
		Handler:           mux,
		ReadTimeout:       200 * time.Millisecond,
		ReadHeaderTimeout: 100 * time.Millisecond,
		MaxHeaderBytes:    1 << 20,
	}
	log.Println("Starting HTTPS server on :8081")
	err := server.ListenAndServe()
	if err != nil {
		log.Fatal("ListenAndServe: ", err)
	}
	log.Default().Panicln("Server start")
}

func userService(ctx context.Context, ch chan Response) {
	select {
	case <-ctx.Done():
		err := "User service over time limit"
		ch <- Response{error: &err, data: ""}
		return
	default:
		ch <- Response{error: nil, data: "User service response successful"}
		return
	}
}

func vectorMemory(ctx context.Context, ch chan Response) {
	time.Sleep(time.Millisecond * 200)
	select {
	case <-ctx.Done():
		err := "Vector service over time limit"
		ch <- Response{error: &err, data: ""}
		return
	default:
		ch <- Response{error: nil, data: "Vector service response successful"}
		return
	}
}

func permissionsService(ctx context.Context, ch chan Response) {
	select {
	case <-ctx.Done():
		err := "Permission service over time limit"
		ch <- Response{error: &err, data: ""}
		return
	default:
		ch <- Response{error: nil, data: "Permission service response successful"}
		return
	}
}
