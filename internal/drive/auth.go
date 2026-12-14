package drive

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	gdrive "google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

const Scope = gdrive.DriveFileScope

// LoadOAuthConfig parses ~/.config/madcap/credentials.json with drive.file scope.
func LoadOAuthConfig(credentialsPath string) (*oauth2.Config, error) {
	b, err := os.ReadFile(credentialsPath)
	if err != nil {
		return nil, fmt.Errorf("read credentials file %s: %w", credentialsPath, err)
	}
	cfg, err := google.ConfigFromJSON(b, Scope)
	if err != nil {
		return nil, fmt.Errorf("parse OAuth credentials %s: %w", credentialsPath, err)
	}
	return cfg, nil
}

// Login executes the interactive localhost OAuth2 authorization code flow and writes tokenPath.
func Login(ctx context.Context, credentialsPath, tokenPath string) (*oauth2.Token, error) {
	cfg, err := LoadOAuthConfig(credentialsPath)
	if err != nil {
		return nil, err
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("start local callback listener: %w", err)
	}
	defer ln.Close()

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		return nil, errors.New("unexpected listener address type")
	}
	cfg.RedirectURL = fmt.Sprintf("http://localhost:%d/callback", tcpAddr.Port)

	state, err := randomHex(16)
	if err != nil {
		return nil, fmt.Errorf("generate oauth state: %w", err)
	}

	type authResult struct {
		code string
		err  error
	}
	resCh := make(chan authResult, 1)

	mux := http.NewServeMux()
	mux.HandleFunc("/callback", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if errMsg := q.Get("error"); errMsg != "" {
			http.Error(w, "Autorização cancelada ou falhou: "+errMsg, http.StatusBadRequest)
			select {
			case resCh <- authResult{err: fmt.Errorf("oauth error: %s", errMsg)}:
			default:
			}
			return
		}
		if q.Get("state") != state {
			http.Error(w, "Estado OAuth inválido.", http.StatusBadRequest)
			select {
			case resCh <- authResult{err: errors.New("oauth state mismatch")}:
			default:
			}
			return
		}
		code := q.Get("code")
		if code == "" {
			http.Error(w, "Código de autorização ausente.", http.StatusBadRequest)
			select {
			case resCh <- authResult{err: errors.New("missing authorization code")}:
			default:
			}
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = fmt.Fprint(w, `<!doctype html><html><body style="font-family:sans-serif;padding:2rem">
<h2>madcap autenticado com sucesso!</h2>
<p>Você já pode fechar esta aba e voltar ao terminal.</p>
</body></html>`)
		select {
		case resCh <- authResult{code: code}:
		default:
		}
	})

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	authURL := cfg.AuthCodeURL(state, oauth2.AccessTypeOffline, oauth2.ApprovalForce)
	fmt.Println("Abra o link abaixo no navegador para autorizar o madcap no Google Drive:")
	fmt.Println()
	fmt.Println("  " + authURL)
	fmt.Println()
	fmt.Printf("Aguardando callback em %s ...\n", cfg.RedirectURL)

	tryOpenBrowser(authURL)

	var res authResult
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res = <-resCh:
		if res.err != nil {
			return nil, res.err
		}
	}

	tok, err := cfg.Exchange(ctx, res.code)
	if err != nil {
		return nil, fmt.Errorf("exchange authorization code for token: %w", err)
	}
	if err := SaveToken(tokenPath, tok); err != nil {
		return nil, err
	}
	return tok, nil
}

// LoadToken reads a saved OAuth2 token from disk.
func LoadToken(tokenPath string) (*oauth2.Token, error) {
	f, err := os.Open(tokenPath)
	if err != nil {
		return nil, fmt.Errorf("open token file %s (execute 'madcap login' primeiro): %w", tokenPath, err)
	}
	defer f.Close()
	var tok oauth2.Token
	if err := json.NewDecoder(f).Decode(&tok); err != nil {
		return nil, fmt.Errorf("decode token file %s: %w", tokenPath, err)
	}
	return &tok, nil
}

// SaveToken persists an OAuth2 token with 0600 permissions.
func SaveToken(tokenPath string, tok *oauth2.Token) error {
	if err := os.MkdirAll(filepath.Dir(tokenPath), 0o700); err != nil {
		return fmt.Errorf("create token dir: %w", err)
	}
	b, err := json.MarshalIndent(tok, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal token: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(tokenPath), ".token.tmp.*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, tokenPath)
}

// persistingTokenSource wraps an oauth2.TokenSource and writes refreshed tokens back to disk.
type persistingTokenSource struct {
	mu        sync.Mutex
	base      oauth2.TokenSource
	tokenPath string
	lastToken *oauth2.Token
}

func (p *persistingTokenSource) Token() (*oauth2.Token, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	tok, err := p.base.Token()
	if err != nil {
		return nil, err
	}
	if p.lastToken == nil || tok.AccessToken != p.lastToken.AccessToken || tok.RefreshToken != p.lastToken.RefreshToken {
		_ = SaveToken(p.tokenPath, tok)
		cp := *tok
		p.lastToken = &cp
	}
	return tok, nil
}

// NewClient initializes an authenticated Google Drive API v3 client.
func NewClient(ctx context.Context, credentialsPath, tokenPath string) (*Client, error) {
	cfg, err := LoadOAuthConfig(credentialsPath)
	if err != nil {
		return nil, err
	}
	tok, err := LoadToken(tokenPath)
	if err != nil {
		return nil, err
	}
	ts := &persistingTokenSource{
		base:      cfg.TokenSource(ctx, tok),
		tokenPath: tokenPath,
		lastToken: tok,
	}
	svc, err := gdrive.NewService(ctx, option.WithTokenSource(ts))
	if err != nil {
		return nil, fmt.Errorf("create Google Drive service: %w", err)
	}
	return &Client{
		svc:         svc,
		folderCache: make(map[string]string),
	}, nil
}

func randomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func tryOpenBrowser(url string) {
	if _, err := exec.LookPath("xdg-open"); err != nil {
		return
	}
	cmd := exec.Command("xdg-open", url)
	_ = cmd.Start()
}
