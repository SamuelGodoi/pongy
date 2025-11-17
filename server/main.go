package main

import (
    "encoding/json"
    "log"
    "math/rand"
    "net/http"
    "os"
    "sync"
    "time"

    "github.com/gorilla/websocket"
)

type Room struct {
    Code       string
    Token      string
    CreatedAt  time.Time
    Host       *Client
    Controllers map[*Client]bool
    Player1    *Client
    Player2    *Client
    mu         sync.Mutex
}

type Client struct {
    Conn   *websocket.Conn
    Role   string // "host" or "controller"
    Room   *Room
    SendCh chan []byte
    LastSeen time.Time
    PlayerNum int // 1 or 2 for controllers; 0 otherwise
    // Sprint 6: simple per-client rate limiting
    RateCount int
    RateWindowStart time.Time
}

var rooms = struct {
    mu   sync.Mutex
    data map[string]*Room
}{data: make(map[string]*Room)}

var upgrader = websocket.Upgrader{
    ReadBufferSize:  1024,
    WriteBufferSize: 1024,
    CheckOrigin: func(r *http.Request) bool {
        // MVP: allow all origins during local development
        return true
    },
}

func randomCode(n int) string {
    letters := []rune("ABCDEFGHJKLMNPQRSTUVWXYZ23456789")
    b := make([]rune, n)
    for i := range b {
        b[i] = letters[rand.Intn(len(letters))]
    }
    return string(b)
}

func createRoomHandler(w http.ResponseWriter, r *http.Request) {
    rooms.mu.Lock()
    defer rooms.mu.Unlock()
    code := randomCode(6)
    token := randomCode(8)
    room := &Room{Code: code, Token: token, CreatedAt: time.Now(), Controllers: make(map[*Client]bool)}
    rooms.data[code] = room
    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(map[string]string{"code": code, "token": token})
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
    role := r.URL.Query().Get("role")
    code := r.URL.Query().Get("room")
    token := r.URL.Query().Get("token")
    if role != "host" && role != "controller" {
        http.Error(w, "invalid role", http.StatusBadRequest)
        return
    }
    rooms.mu.Lock()
    room := rooms.data[code]
    rooms.mu.Unlock()
    if room == nil {
        http.Error(w, "room not found", http.StatusNotFound)
        return
    }
    if role == "controller" {
        if token == "" || token != room.Token {
            http.Error(w, "unauthorized", http.StatusUnauthorized)
            return
        }
    }

    conn, err := upgrader.Upgrade(w, r, nil)
    if err != nil {
        log.Println("upgrade error:", err)
        return
    }

    client := &Client{Conn: conn, Role: role, Room: room, SendCh: make(chan []byte, 16), LastSeen: time.Now(), RateWindowStart: time.Now()}

    // Register client
    room.mu.Lock()
    if role == "host" {
        room.Host = client
    } else {
        // capacity and assignment
        if room.Player1 == nil {
            room.Player1 = client
            client.PlayerNum = 1
            log.Printf("controller connected: room=%s player=1 remote=%s", room.Code, r.RemoteAddr)
        } else if room.Player2 == nil {
            room.Player2 = client
            client.PlayerNum = 2
            log.Printf("controller connected: room=%s player=2 remote=%s", room.Code, r.RemoteAddr)
        } else {
            room.mu.Unlock()
            conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","code":"room_full"}`))
            conn.Close()
            return
        }
        room.Controllers[client] = true
        // notify host
        if room.Host != nil {
            status := map[string]interface{}{"type":"controller_status","player": client.PlayerNum, "status":"connected", "ts": time.Now().UnixNano()}
            sendJSON(room.Host, status)
        }
    }
    room.mu.Unlock()

    // Send ack
    ack := map[string]interface{}{"type": "ack", "role": role, "room": room.Code, "ts": time.Now().UnixNano()}
    if client.PlayerNum != 0 { ack["player"] = client.PlayerNum }
    sendJSON(client, ack)

    // Start writer goroutine
    go func() {
        for msg := range client.SendCh {
            client.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
            if err := client.Conn.WriteMessage(websocket.TextMessage, msg); err != nil {
                log.Println("write error:", err)
                break
            }
        }
        client.Conn.Close()
    }()

    // Server ping ticker: send ping frames so browser replies with pong and keeps the read deadline fresh
    pingDone := make(chan struct{})
    go func() {
        ticker := time.NewTicker(20 * time.Second)
        defer ticker.Stop()
        for {
            select {
            case <-ticker.C:
                // Use control frame for ping
                client.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
                if err := client.Conn.WriteControl(websocket.PingMessage, []byte(""), time.Now().Add(5*time.Second)); err != nil {
                    log.Println("ping error:", err)
                    return
                }
            case <-pingDone:
                return
            }
        }
    }()

    // Reader loop
    client.Conn.SetReadLimit(1 << 20)
    client.Conn.SetReadDeadline(time.Now().Add(60 * time.Second))
    client.Conn.SetPongHandler(func(string) error {
        client.Conn.SetReadDeadline(time.Now().Add(60 * time.Second))
        return nil
    })

    for {
        _, data, err := client.Conn.ReadMessage()
        if err != nil {
            log.Printf("read error: role=%s room=%s player=%d err=%v", client.Role, client.Room.Code, client.PlayerNum, err)
            break
        }
        // Reset read deadline on any successful read as well as pong
        client.Conn.SetReadDeadline(time.Now().Add(60 * time.Second))
        client.LastSeen = time.Now()
        // Minimal protocol: ping/pong and relay
        var msg map[string]interface{}
        if err := json.Unmarshal(data, &msg); err != nil {
            continue
        }
        // Sprint 6: per-client rate limiting (~120 msgs/sec)
        now := time.Now()
        if now.Sub(client.RateWindowStart) > time.Second {
            client.RateWindowStart = now
            client.RateCount = 0
        }
        client.RateCount++
        if client.RateCount > 120 {
            // drop quietly to protect server/host
            continue
        }
        t, _ := msg["type"].(string)
        switch t {
        case "ping":
            // Echo back client ts for RTT calculation and include server time
            var clientTs interface{} = msg["ts"]
            pong := map[string]interface{}{"type": "pong", "ts": clientTs, "serverTs": time.Now().UnixNano()}
            sendJSON(client, pong)
        case "heartbeat":
            // no-op for now
        case "motion":
            // Validate schema and values
            vYVal, ok := msg["vY"].(float64)
            if !ok {
                // Some JSON decoders might give numbers as float64; reject non-numeric
                continue
            }
            if vYVal != vYVal || vYVal > 50 || vYVal < -50 { // NaN or extreme values
                continue
            }
            // Relay to host with player and server timestamp
            client.Room.mu.Lock()
            host := client.Room.Host
            client.Room.mu.Unlock()
            if host != nil && client.Role == "controller" {
                msg["serverTs"] = time.Now().UnixNano()
                msg["player"] = client.PlayerNum
                sendJSON(host, msg)
            }
        case "hello":
            // Relay a simple hello for host visibility
            client.Room.mu.Lock()
            host := client.Room.Host
            client.Room.mu.Unlock()
            if host != nil && client.Role == "controller" {
                msg["serverTs"] = time.Now().UnixNano()
                msg["player"] = client.PlayerNum
                sendJSON(host, msg)
            }
        default:
            // Unknown message types are ignored for security hardening
            continue
        }
    }

    // Unregister client
    client.Room.mu.Lock()
    if client.Role == "host" {
        if client.Room.Host == client {
            client.Room.Host = nil
        }
    } else {
        delete(client.Room.Controllers, client)
        if client.Room.Player1 == client { client.Room.Player1 = nil }
        if client.Room.Player2 == client { client.Room.Player2 = nil }
        // notify host of disconnect
        if client.Room.Host != nil && client.PlayerNum != 0 {
            status := map[string]interface{}{"type":"controller_status","player": client.PlayerNum, "status":"disconnected", "ts": time.Now().UnixNano()}
            sendJSON(client.Room.Host, status)
        }
    }
    client.Room.mu.Unlock()
    close(client.SendCh)
    close(pingDone)
}

func sendJSON(c *Client, v interface{}) {
    b, _ := json.Marshal(v)
    c.SendCh <- b
}

func main() {
    rand.Seed(time.Now().UnixNano())
    mux := http.NewServeMux()

    mux.HandleFunc("/api/create_room", createRoomHandler)
    mux.HandleFunc("/ws", wsHandler)
    fs := http.FileServer(http.Dir("public"))
    mux.Handle("/", fs)

    // Stale cleanup goroutine: mark controllers disconnected if no messages for 60s
    go func() {
        ticker := time.NewTicker(5 * time.Second)
        defer ticker.Stop()
        for range ticker.C {
            rooms.mu.Lock()
            for _, room := range rooms.data {
                room.mu.Lock()
                // check player1
                if room.Player1 != nil {
                    if time.Since(room.Player1.LastSeen) > 60*time.Second {
                        c := room.Player1
                        room.Player1 = nil
                        delete(room.Controllers, c)
                        if room.Host != nil {
                            status := map[string]interface{}{"type":"controller_status","player": 1, "status":"disconnected", "ts": time.Now().UnixNano()}
                            sendJSON(room.Host, status)
                        }
                        c.Conn.Close()
                    }
                }
                // check player2
                if room.Player2 != nil {
                    if time.Since(room.Player2.LastSeen) > 60*time.Second {
                        c := room.Player2
                        room.Player2 = nil
                        delete(room.Controllers, c)
                        if room.Host != nil {
                            status := map[string]interface{}{"type":"controller_status","player": 2, "status":"disconnected", "ts": time.Now().UnixNano()}
                            sendJSON(room.Host, status)
                        }
                        c.Conn.Close()
                    }
                }
                room.mu.Unlock()
            }
            rooms.mu.Unlock()
        }
    }()

    // Sprint 7: configurable port via env (PONGY_PORT or PORT)
    port := os.Getenv("PONGY_PORT")
    if port == "" { port = os.Getenv("PORT") }
    if port == "" { port = "8080" }
    addr := ":" + port
    srv := &http.Server{Addr: addr, Handler: mux}
    log.Printf("Pongy server listening on http://localhost:%s", port)
    if err := srv.ListenAndServe(); err != nil {
        log.Fatal(err)
    }
}