---
dataset:
  id: "series"
  fonte: "ipeadata"
  titulo: "Séries do Ipeadata (metadados)"
  resumo: "Catálogo das séries do Ipeadata: nome, base, fonte, periodicidade, unidade, tema e situação de cada série."
  orgao: "Instituto de Pesquisa Econômica Aplicada (Ipea)"
  pagina_oficial: "http://www.ipeadata.gov.br/api/"
  licenca: "Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx"
  periodicidade: "atualizada continuamente pelo Ipea; o fetcher guarda um retrato por coleta"
  cobertura: {inicio: "2026-11", fim: "2026-11"}
  unidade: "uma série do Ipeadata"
  granularidade: {espacial: "não se aplica", temporal: "não se aplica"}
  formato_bruto: "JSON da API OData v4 do Ipeadata (`{\"value\": [...]}`), UTF-8, nomes de campo em maiúsculas"
  lake: {estado: convertido, particoes: [], chave: [codigo_serie], colunas: 16}
  dados_pessoais: "nenhum"
  eras: []
  revisado_em: "2026-12-17"
  versao_fetcher: "0.3.2"
---

# Séries do Ipeadata (metadados)

## Resumo

O catálogo de séries do Ipeadata é a tabela de metadados que descreve cada série de valores: base (macroeconômica, regional ou social), nome, comentário, fonte original, periodicidade, unidade, multiplicador, tema e se ainda é atualizada. É a chave para interpretar `valores` e `valores_regional`: a unidade e o fator de escala de cada série estão aqui, não nos valores.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `ipeadata/series` |
| Órgão | Instituto de Pesquisa Econômica Aplicada (Ipea) |
| Página oficial | http://www.ipeadata.gov.br/api/ |
| Licença | Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx |
| Periodicidade | atualizada continuamente pelo Ipea; o fetcher guarda um retrato por coleta |
| Cobertura | 2026-11 a 2026-11 |
| Unidade (uma linha) | uma série do Ipeadata |
| Granularidade | espacial: não se aplica; temporal: não se aplica |
| Formato bruto | JSON da API OData v4 do Ipeadata (`{"value": [...]}`), UTF-8, nomes de campo em maiúsculas |
| Estado no lake | convertido |
| Partições | — |
| Chave | `codigo_serie` |
| Colunas | 16 |
| Unidades de medida | — |
| Dados pessoais | nenhum |
| Eras | nenhuma |
| Revisado em | 2026-12-17 |
| Versão do fetcher | 0.3.2 |

## Origem e coleta

- O fetcher chama a API OData v4 do Ipeadata (`http://www.ipeadata.gov.br/api/odata4/`) e grava a resposta como JSON na pasta `dimensoes/`, com o nome `metadados@20261105.json`. O carimbo é fixo e não é a data da coleta: os endpoints não informam versão, e o carimbo fixo faz o arquivo ser substituído no mesmo lugar quando a dimensão muda.
- O conversor lê a lista `value` do JSON e grava um único Parquet.
- Entidade da API: `Metadados`. O arquivo no bruto tinha 7,5 MB em 2026-11-10.

## Conteúdo

- Uma linha por série. Amostra de 2026-11-10 (arquivo `@20261105`): 4.136 séries, todas com `codigo_serie` distinto.
- Por base: 2.510 macroeconômicas (1.840 ativas e 670 inativas), 523 regionais e 1.103 sociais; séries regionais e sociais não têm situação (`status_serie` vazio).
- Por periodicidade (`nome_periodicidade`): 1.586 mensais, 1.354 anuais, 619 decenais, 469 trimestrais, 51 quadrienais, 38 diárias, 8 `Não se aplica`, 6 irregulares e 5 quinquenais.
- 91 fontes (`sigla_fonte`) e 65 temas. Última atualização registrada: 2026-11-05.
- Dos arquivos de valores no bruto, 4.138 códigos de série têm arquivo; 4.135 estão no catálogo, e 1 série do catálogo (`ivsc_ivs_capital_humano_p`, base macroeconômica, anual) não tem arquivo de valores.

## Variáveis

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `codigo_serie` | `SERCODIGO` | texto | Código único da série, como a fonte publica (por exemplo ABATE12_ABPEBO12); junta com a coluna codigo_serie dos valores. | — | — |
| `nome_serie` | `SERNOME` | texto | Nome da série, em português. | — | — |
| `descricao_serie` | `SERCOMENTARIO` | texto | Comentários sobre a série, em português; pode conter HTML e tabulações. | — | — |
| `data_hora_atualizacao` | `SERATUALIZACAO` | data e hora | Instante da última carga de dados na série, convertido para UTC (a fonte grava com o fuso, por exemplo -03:00). | — | — |
| `nome_base` | `BASNOME` | texto | Nome da base de dados da série: Macroeconômico, Regional ou Social. | — | — |
| `sigla_fonte` | `FNTSIGLA` | texto | Sigla ou nome abreviado da fonte da série. | — | — |
| `nome_fonte` | `FNTNOME` | texto | Nome completo da fonte da série. | — | — |
| `url_fonte` | `FNTURL` | texto | Endereço do site da fonte da série; vazio em parte das séries. | — | — |
| `nome_periodicidade` | `PERNOME` | texto | Nome da periodicidade, como a fonte publica: Diária, Mensal, Trimestral, Anual, Decenal, Quinquenal, Quadrienal, Irregular ou Não se aplica. A partição periodicidade dos valores é este texto em minúsculas e sem acento. | — | — |
| `nome_unidade` | `UNINOME` | texto | Nome da unidade dos valores da série. | — | — |
| `nome_multiplicador` | `MULNOME` | texto | Nome do fator multiplicador dos valores da série (mil, milhões, bilhões e outros); nulo quando não há (a fonte manda vazio ou um espaço). | — | — |
| `status_serie` | `SERSTATUS` | texto | Indica se uma série macroeconômica ainda é atualizada: A (ativa) ou I (inativa); as regionais e sociais não têm. | — | — |
| `codigo_tema` | `TEMCODIGO` | texto | Código do tema da série, como texto; junta com codigo_tema do dataset temas. | — | — |
| `codigo_pais` | `PAICODIGO` | texto | Código do país ou região da série (BRA, USA, WRLD); só vale para séries macroeconômicas. Junta com codigo_pais do dataset paises. | — | — |
| `e_numerica` | `SERNUMERICA` | lógico | Verdadeiro quando a série tem valores numéricos e falso quando são alfanuméricos. | — | — |
| `ativa` | `ativa` | lógico | Verdadeiro quando a série está ativa: status_serie A ou vazio (as regionais e sociais contam como ativas); falso para I. Coluna derivada pelo conversor. | — | — |

## No lake

- Dataset `ipeadata/series`, sem partição: um Parquet `metadados.parquet`.
- Chave natural (amostra): `codigo_serie`, sem repetição.
- Os nomes e os tipos das colunas vêm do contrato de colunas do fetcher (`contratos/<dataset_id>.columns.toml`), que também guarda a chave de cada coluna na fonte. Uma chave nova na fonte faz a conversão do arquivo falhar até o contrato declará-la; um valor fora do tipo declarado também (só uma fração mínima, 0,1%, vira nulo, e a contagem fica no rodapé do Parquet, `quantilica.cast_nulls`).
- O conversor lê `value` e acrescenta `ativa` a partir de `status_serie` (`A` ou vazio é ativa). `data_hora_atualizacao` é um instante em UTC (a fonte manda o fuso, `-03:00`); `codigo_tema` é texto, como todo código; `e_numerica` é lógico.
- A API do Ipeadata documenta um campo `PAICODIGO` e um `SERNUMERICA` bit; ambos chegam como estão.

## Cuidados de uso

- **Unidade e escala moram aqui.** `valores.valor` vem como a fonte publicou; para saber se é R$ mil, milhões ou índice, consulte `nome_unidade` e `nome_multiplicador` da série. Não compare séries sem isso.
- **`nome_multiplicador` nulo.** A fonte manda um espaço em branco em 165 séries e nada em outras 2.905 (conferido em 2026-12-17); o lake grava nulo nos dois casos, que significam "sem multiplicador".
- **Inativas.** 670 séries macroeconômicas têm `status_serie = I`: não são mais atualizadas. Séries regionais e sociais não têm essa informação e `ativa` as marca como verdadeiras mesmo sem atualização garantida.
- **Séries de terceiros.** `nome_fonte` mostra a fonte original (91 fontes). O termo de uso do Ipeadata não detalha condições por fonte; a verificação por série não foi feita.
- **Sem arquivo de valores.** O catálogo tem séries sem valores no bruto (1 em 2026-11-10).
- **Retrato, sem histórico.** A dimensão é a lista vigente na data da coleta (2026-11-05); mudanças anteriores não ficam registradas.
- **Nomes de coluna.** O lake usa nomes descritivos em português, não os da API (`SERNOME` vira `nome_serie`); a tabela Variáveis mostra a chave de cada coluna na fonte.

## Exemplos

Séries macroeconômicas ativas mensais de fontes IBGE, com unidade e multiplicador:

```python
import duckdb

duckdb.sql("""
    SELECT codigo_serie, nome_serie, nome_unidade, nome_multiplicador
    FROM read_parquet('lake/ipeadata/series/*.parquet')
    WHERE nome_base = 'Macroeconômico' AND ativa AND nome_periodicidade = 'Mensal' AND sigla_fonte LIKE 'IBGE%'
    ORDER BY codigo_serie
    LIMIT 20
""").show()
```

## Referências

- API do Ipeadata (descrição das entidades e colunas): http://www.ipeadata.gov.br/api/
- Direitos de uso: http://www.ipeadata.gov.br/iframe_direitouso.aspx
- Ipeadata: http://www.ipeadata.gov.br
