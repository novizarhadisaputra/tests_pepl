package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"log"

	"github.com/gofiber/fiber/v2"
	"github.com/redis/go-redis/v9"
)

var (
	ctx    = context.Background()
	rdb    *redis.Client
	prefix = "login_"
)

type registerReq struct {
	Username string `json:"username"`
	Realname string `json:"realname"`
	Email    string `json:"email"`
	Password string `json:"password"`
}

type userVal struct {
	Realname string `json:"realname"`
	Email    string `json:"email"`
	Password string `json:"password"` // sha1 hex
}

type loginReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func sha1Hex(s string) string {
	sum := sha1.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func main() {
	rdb = redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})

	app := fiber.New()

	// register user -> simpan ke Redis
	app.Post("/register", func(c *fiber.Ctx) error {
		var in registerReq
		if err := c.BodyParser(&in); err != nil {
			return fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
		key := prefix + in.Username

		exists, err := rdb.Exists(ctx, key).Result()
		if err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, err.Error())
		}
		if exists > 0 {
			return fiber.NewError(fiber.StatusConflict, "username already exists")
		}

		val := userVal{
			Realname: in.Realname,
			Email:    in.Email,
			Password: sha1Hex(in.Password),
		}
		raw, _ := json.Marshal(val)
		if err := rdb.Set(ctx, key, raw, 0).Err(); err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, err.Error())
		}
		return c.Status(fiber.StatusCreated).JSON(fiber.Map{"ok": true})
	})

	// login -> verifikasi password sha1
	app.Post("/login", func(c *fiber.Ctx) error {
		var in loginReq
		if err := c.BodyParser(&in); err != nil {
			return fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
		key := prefix + in.Username

		raw, err := rdb.Get(ctx, key).Bytes()
		if err == redis.Nil {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid credentials")
		}
		if err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, err.Error())
		}

		var u userVal
		if err := json.Unmarshal(raw, &u); err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, err.Error())
		}
		if u.Password != sha1Hex(in.Password) {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid credentials")
		}
		return c.JSON(fiber.Map{"ok": true, "realname": u.Realname, "email": u.Email})
	})

	log.Fatal(app.Listen(":3000"))
}
