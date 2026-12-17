---
dataset:
  id: "temas"
  fonte: "ipeadata"
  titulo: "Temas do Ipeadata"
  resumo: "Lista de temas e subtemas que classificam as séries do Ipeadata."
  orgao: "Instituto de Pesquisa Econômica Aplicada (Ipea)"
  pagina_oficial: "http://www.ipeadata.gov.br/api/"
  licenca: "Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx"
  periodicidade: "atualizada pelo Ipea quando os temas mudam; um retrato por coleta"
  cobertura: {inicio: "2026-11", fim: "2026-11"}
  unidade: "um tema ou subtema"
  granularidade: {espacial: "não se aplica", temporal: "não se aplica"}
  formato_bruto: "JSON da API OData v4 do Ipeadata (`{\"value\": [...]}`), UTF-8, nomes de campo em maiúsculas"
  lake: {estado: convertido, particoes: [], chave: [codigo_tema], colunas: 3}
  dados_pessoais: "nenhum"
  eras: []
  revisado_em: "2026-12-17"
  versao_fetcher: "0.3.2"
---

# Temas do Ipeadata

## Resumo

Os temas organizam as séries do Ipeadata em assuntos (por exemplo, Agropecuária) e subtemas. Cada série aponta para um tema por `series.codigo_tema`.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `ipeadata/temas` |
| Órgão | Instituto de Pesquisa Econômica Aplicada (Ipea) |
| Página oficial | http://www.ipeadata.gov.br/api/ |
| Licença | Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx |
| Periodicidade | atualizada pelo Ipea quando os temas mudam; um retrato por coleta |
| Cobertura | 2026-11 a 2026-11 |
| Unidade (uma linha) | um tema ou subtema |
| Granularidade | espacial: não se aplica; temporal: não se aplica |
| Formato bruto | JSON da API OData v4 do Ipeadata (`{"value": [...]}`), UTF-8, nomes de campo em maiúsculas |
| Estado no lake | convertido |
| Partições | — |
| Chave | `codigo_tema` |
| Colunas | 3 |
| Unidades de medida | — |
| Dados pessoais | nenhum |
| Eras | nenhuma |
| Revisado em | 2026-12-17 |
| Versão do fetcher | 0.3.2 |

## Origem e coleta

- O fetcher chama a API OData v4 do Ipeadata (`http://www.ipeadata.gov.br/api/odata4/`) e grava a resposta como JSON na pasta `dimensoes/`, com o nome `temas@20261105.json`. O carimbo é fixo e não é a data da coleta: os endpoints não informam versão, e o carimbo fixo faz o arquivo ser substituído no mesmo lugar quando a dimensão muda.
- O conversor lê a lista `value` do JSON e grava um único Parquet.
- Entidade da API: `Temas`.

## Conteúdo

- Uma linha por tema ou subtema. Amostra de 2026-11-10: 65 registros; 27 sem tema pai (temas) e 38 com tema pai (subtemas), distribuídos entre 8 temas pais.
- A hierarquia tem um só nível: cada subtema pertence a um único tema.

## Variáveis

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `codigo_tema` | `TEMCODIGO` | texto | Código único do tema, como texto. | — | — |
| `codigo_tema_pai` | `TEMCODIGO_PAI` | texto | Código do tema pai; nulo indica que o registro é um tema, preenchido que é um subtema. | — | — |
| `nome_tema` | `TEMNOME` | texto | Nome do tema, em português. | — | — |

## No lake

- Dataset `ipeadata/temas`, sem partição; um Parquet `temas.parquet`.
- Chave: `codigo_tema`, sem repetição na amostra.
- Os nomes e os tipos das colunas vêm do contrato de colunas do fetcher (`contratos/<dataset_id>.columns.toml`), que também guarda a chave de cada coluna na fonte. Uma chave nova na fonte faz a conversão do arquivo falhar até o contrato declará-la; um valor fora do tipo declarado também (só uma fração mínima, 0,1%, vira nulo, e a contagem fica no rodapé do Parquet, `quantilica.cast_nulls`).
- Os códigos são texto (`codigo_tema` e `codigo_tema_pai`, como `series.codigo_tema`); `codigo_tema_pai` é nulo nos temas.

## Cuidados de uso

- **Subtemas cruzam com séries.** O `codigo_tema` de uma série pode ser de um subtema; para agrupar por tema, junte `codigo_tema_pai`.
- **Retrato, sem histórico.** A dimensão é a lista vigente na data da coleta (2026-11-05); mudanças anteriores não ficam registradas.
- **Nomes de coluna.** O lake usa nomes descritivos em português, não os da API (`SERNOME` vira `nome_serie`); a tabela Variáveis mostra a chave de cada coluna na fonte.

## Exemplos

Subtemas com o nome do tema pai:

```python
import duckdb

duckdb.sql("""
    SELECT s.codigo_tema, s.nome_tema AS subtema, p.nome_tema AS tema
    FROM read_parquet('lake/ipeadata/temas/*.parquet') s
    JOIN read_parquet('lake/ipeadata/temas/*.parquet') p ON s.codigo_tema_pai = p.codigo_tema
    ORDER BY tema, subtema
""").show()
```

## Referências

- API do Ipeadata: http://www.ipeadata.gov.br/api/
