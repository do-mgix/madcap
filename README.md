# madcap

Protótipo funcional do **madcap** para Ubuntu Linux: gerenciador de sincronização contínua estilo Git (sem commits locais) usando o Google Drive do próprio usuário (**BYOC - Bring Your Own Credentials**).

## Arquitetura do Projeto

```text
cmd/madcap/          # CLI (Cobra): login, init, service, status, ghost, fetch, parallel
internal/config/     # .mc/config.toml, .mc/ignore, ~/.config/madcap/caps.toml e precedência de Caps aninhados
internal/store/      # SQLite (modernc.org/sqlite, pure Go, WAL) em .mc/state.db + hash BLAKE3
internal/ghost/      # Leitura/escrita atômica de stubs .mcg (TOML)
internal/drive/      # OAuth2 Desktop (escopo drive.file) e Google Drive API v3 (live/ e parallel/)
internal/watcher/    # Daemon único global (fsnotify) com deduplicação de watches, debounce 2s e anti-loop
```

### Estrutura no Google Drive (`drive.file`)

```text
madcap/
└── <cap-id>/
    ├── live/        # Espelho atual dos arquivos sincronizados
    └── parallel/    # Lixeira com retenção configurável (padrão: 14 dias)
```

---

## 1. Compilação, Instalação Local e Testes

Requer **Go 1.22+** no Ubuntu Linux (sem CGO).

Compilar e instalar localmente em `~/.local/bin/madcap`:

```bash
make build
```

Ou manualmente:

```bash
go build -o madcap ./cmd/madcap
install -Dm755 ./madcap ~/.local/bin/madcap
```

Rodar testes:

```bash
make test
```

---

## 2. Como Gerar o `credentials.json` no Google Cloud Console (BYOC)

1. Acesse o [Google Cloud Console](https://console.cloud.google.com/) e crie um novo projeto (ex.: `madcap-sync`).
2. **Habilite a Google Drive API**:
   - No menu lateral, vá em **APIs e Serviços → Biblioteca**.
   - Procure por **Google Drive API** e clique em **Ativar**.
3. **Configure a Tela de Consentimento OAuth (Modo de Teste)**:
   - Vá em **APIs e Serviços → Tela de permissão OAuth** (ou **Google Auth Platform → Branding / Audience**).
   - Escolha **Externo** (para contas Gmail pessoais).
   - Preencha nome do app (ex.: `madcap`), e-mail de suporte e e-mail de contato do desenvolvedor.
   - Em **Escopos**, adicione `https://www.googleapis.com/auth/drive.file` (acesso restrito apenas aos arquivos criados pelo próprio `madcap`).
   - Em **Usuários de teste (Test users)**, adicione o **seu próprio e-mail do Google** e mantenha o app em modo **Teste** (não é necessário publicar nem verificar o app).
4. **Crie a Credencial OAuth Desktop**:
   - Vá em **APIs e Serviços → Credenciais → + Criar credenciais → ID do cliente OAuth**.
   - Em **Tipo de aplicativo**, selecione **App para computador (Desktop app)**.
   - Dê um nome (ex.: `madcap-ubuntu`) e clique em **Criar**.
   - Clique em **Fazer download do JSON**.
5. **Salve o arquivo no local esperado pelo madcap**:

```bash
mkdir -p ~/.config/madcap
mv ~/Downloads/client_secret_*.json ~/.config/madcap/credentials.json
chmod 600 ~/.config/madcap/credentials.json
```

6. **Faça login**:

```bash
./madcap login
```

O comando exibirá o link de autorização (e tentará abrir o navegador via `xdg-open`), receberá o callback em `localhost` e salvará o token OAuth em `~/.config/madcap/token.json`.

---

## 3. Testando o Fluxo Completo em `/tmp/teste-madcap`

Antes de inicializar a sua pasta `~`, teste todo o ciclo em um diretório isolado:

```bash
# 1. Criar pasta de teste e inicializar o Cap
mkdir -p /tmp/teste-madcap/docs
cd /tmp/teste-madcap
/home/mine/madcap/madcap init teste1 --profile dev

# 2. Iniciar o daemon em foreground (em um terminal) ou em background (--daemon)
/home/mine/madcap/madcap service start --daemon
# (Para acompanhar os logs: tail -f ~/.config/madcap/daemon.log)

# 3. Criar e modificar arquivos (aguarde ~2-3s para o debounce + upload)
echo "olá madcap" > /tmp/teste-madcap/docs/nota.txt
dd if=/dev/urandom of=/tmp/teste-madcap/video.mp4 bs=1M count=2 status=none
sleep 4

# 4. Verificar status dos Caps, rastreados, ghosts e fila pendente
/home/mine/madcap/madcap status

# 5. Converter arquivo grande em Ghost (.mcg) e depois baixar de volta (fetch)
/home/mine/madcap/madcap ghost /tmp/teste-madcap/video.mp4
cat /tmp/teste-madcap/video.mp4.mcg
/home/mine/madcap/madcap fetch /tmp/teste-madcap/video.mp4.mcg

# 6. Apagar um arquivo localmente -> daemon move para parallel/ no Drive (14 dias TTL)
rm /tmp/teste-madcap/docs/nota.txt
sleep 4

# 7. Listar itens na lixeira parallel/ e restaurar de volta para live/ + disco local
/home/mine/madcap/madcap parallel ls
/home/mine/madcap/madcap parallel restore docs/nota.txt
# (Opcional: restaurar apenas como stub .mcg usando --ghost)
# /home/mine/madcap/madcap parallel restore docs/nota.txt --ghost

# 8. Parar o daemon ao encerrar o teste
/home/mine/madcap/madcap service stop
```

> **Dica:** Para testar com configuração completamente isolada (sem mexer em `~/.config/madcap`), defina `export MADCAP_CONFIG_DIR=/tmp/teste-madcap-config` e copie seu `credentials.json` para lá.

---

## 4. Executando via `systemd --user` no Ubuntu

Para manter o daemon rodando continuamente na sessão do usuário:

```ini
# ~/.config/systemd/user/madcap.service
[Unit]
Description=madcap continuous Google Drive sync daemon
After=network-online.target

[Service]
ExecStart=%h/.local/bin/madcap service start
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

Ative o serviço:

```bash
systemctl --user daemon-reload
systemctl --user enable --now madcap.service
journalctl --user -u madcap.service -f
```
