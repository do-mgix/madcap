package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/drive"
)

func init() {
	rootCmd.AddCommand(loginCmd)
}

var loginCmd = &cobra.Command{
	Use:   "login",
	Short: "Autentica no Google Drive via OAuth2 (BYOC)",
	RunE: func(cmd *cobra.Command, args []string) error {
		credsPath, err := config.CredentialsPath()
		if err != nil {
			return err
		}
		tokenPath, err := config.TokenPath()
		if err != nil {
			return err
		}
		if _, err := os.Stat(credsPath); errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf(
				"arquivo de credenciais não encontrado em %s\n"+
					"Crie uma credencial OAuth Desktop no Google Cloud Console e salve o JSON neste caminho (veja o README.md)",
				credsPath,
			)
		}

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		if _, err := drive.Login(ctx, credsPath, tokenPath); err != nil {
			return err
		}
		fmt.Printf("Login concluído com sucesso! Token salvo em %s\n", tokenPath)
		return nil
	},
}
