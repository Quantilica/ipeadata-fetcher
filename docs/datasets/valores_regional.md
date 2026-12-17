---
dataset:
  id: "valores_regional"
  fonte: "ipeadata"
  titulo: "Valores das séries regionais e sociais do Ipeadata"
  resumo: "Observações (data, território e valor) das séries regionais e sociais do Ipeadata, uma linha por série, data e território."
  orgao: "Instituto de Pesquisa Econômica Aplicada (Ipea)"
  pagina_oficial: "http://www.ipeadata.gov.br/api/"
  licenca: "Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx"
  periodicidade: "varia por série (trimestral a decenal na amostra; ver `series.nome_periodicidade`)"
  cobertura: {inicio: "1985", fim: "em-curso"}
  unidade: "valor de uma série regional ou social em uma data e um território"
  granularidade: {espacial: "Brasil, regiões, estados, municípios e outros níveis (AMC, mesorregião, microrregião, área metropolitana)", temporal: "da data da observação: trimestre a década, conforme a série"}
  formato_bruto: "JSON da API OData v4 do Ipeadata (função `ValoresSerie`), um arquivo por série; um arquivo mistura vários níveis territoriais"
  lake: {estado: convertido, particoes: [nivel, periodicidade, ano], chave: [codigo_serie, data, nome_nivel_territorial, codigo_territorio], colunas: 6}
  unidades_de_medida:
    valor: "varia por série (series.nome_unidade e series.nome_multiplicador)"
  dados_pessoais: "nenhum"
  eras: []
  revisado_em: "2026-12-17"
  versao_fetcher: "0.3.2"
---

# Valores das séries regionais e sociais do Ipeadata

## Resumo

Valores das séries regionais (por exemplo, agências bancárias e despesas dos entes) e sociais (por exemplo, índices de desenvolvimento humano e dados da PNAD Contínua) do Ipeadata. Cada linha traz o território em `nome_nivel_territorial` e `codigo_territorio`, que se juntam à tabela `territorios`.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `ipeadata/valores_regional` |
| Órgão | Instituto de Pesquisa Econômica Aplicada (Ipea) |
| Página oficial | http://www.ipeadata.gov.br/api/ |
| Licença | Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx |
| Periodicidade | varia por série (trimestral a decenal na amostra; ver `series.nome_periodicidade`) |
| Cobertura | 1985 a em-curso |
| Unidade (uma linha) | valor de uma série regional ou social em uma data e um território |
| Granularidade | espacial: Brasil, regiões, estados, municípios e outros níveis (AMC, mesorregião, microrregião, área metropolitana); temporal: da data da observação: trimestre a década, conforme a série |
| Formato bruto | JSON da API OData v4 do Ipeadata (função `ValoresSerie`), um arquivo por série; um arquivo mistura vários níveis territoriais |
| Estado no lake | convertido |
| Partições | `nivel`, `periodicidade`, `ano` |
| Chave | `codigo_serie`, `data`, `nome_nivel_territorial`, `codigo_territorio` |
| Colunas | 6 |
| Unidades de medida | `valor`: varia por série (series.nome_unidade e series.nome_multiplicador) |
| Dados pessoais | nenhum |
| Eras | nenhuma |
| Revisado em | 2026-12-17 |
| Versão do fetcher | 0.3.2 |

## Origem e coleta

- Mesma coleta de `valores`: um JSON por série da função `ValoresSerie`, nas pastas `regional/`, `social/` e também em `series/` quando a série tem território.
- Arquivos no bruto em 2026-11-10: 166 códigos em `regional/` (16 com mais de uma versão), 2 em `social/` e 90 códigos de `series/` que também estão em `regional/`.
- O conversor decide que a série é regional quando a pasta se chama `regional` ou quando alguma linha tem `NIVNOME` preenchido.

## Conteúdo

- Uma linha por série, data e território. Amostra de 9 séries (5 regionais e 2 sociais, mais 2 de `series/`): 167.746 linhas, 85 datas distintas de 1985-01-01 a 2026-04-01, 13 níveis territoriais, sem chave repetida.
- Níveis na amostra (`nivel`): Brasil, Regioes, Estados, Municipios, Microrregioes, Mesorregioes, Area_metropolitana e AMC_* (1872-00, 20-00, 40-00, 60-00, 70-00, 91-00).
- Periodicidades na amostra: anual 146.381 linhas, decenal 16.776 e trimestral 4.589.
- A cobertura inicial de 1985 vem da amostra e não vale para todas as séries.

## Variáveis

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `codigo_serie` | `SERCODIGO` | texto | Código da série, como a fonte publica; junta com codigo_serie do dataset series. É também o valor de _origem. | — | 1820 a 2026 |
| `data` | `VALDATA` | data | Data da observação (o dia, o primeiro dia do mês ou do ano, conforme a periodicidade da série). A fonte entrega o instante da meia-noite com o fuso de Brasília (por exemplo 2020-01-01T00:00:00-03:00, ou -02:00 no horário de verão); o lake guarda a data local escrita, sem deslocar o fuso. | — | 1820 a 2026 |
| `valor` | `VALVALOR` | número | Valor da série na data e no território, como publicado; nulo onde a série não tem observação. A unidade e a escala variam por série (nome_unidade e nome_multiplicador em series). É float64 porque as séries trazem de nenhuma a muitas casas decimais e valores de escalas muito diferentes. | varia por série | 1820 a 2026 |
| `nome_nivel_territorial` | `NIVNOME` | texto | Nome do nível territorial da observação, como a fonte publica (por exemplo Municípios ou AMC 1872-00); é a partição nivel sem a normalização. | — | 1820 a 2026 |
| `codigo_territorio` | `TERCODIGO` | texto | Código do território dentro do nível: código do IBGE ou interno do Ipeadata; ver territorios. | — | 1820 a 2026 |

## No lake

- Dataset `ipeadata/valores_regional`, particionado por `nivel`, `periodicidade` e `ano` (ano da data da observação, inteiro): `nivel=Municipios/periodicidade=anual/ano=2010/valores_regional_Municipios_anual.parquet`, um arquivo por pasta, com as observações de todas as séries daquele nível e ano. Um arquivo da fonte que mistura níveis ou anos aparece em um arquivo por nível e ano. A coluna `_origem` traz o código da série de cada linha, e o rodapé do Parquet lista as séries do arquivo (`quantilica.members`).
- `nivel` é `nome_nivel_territorial` sem acento nem espaço (`Regiões` vira `Regioes`, `AMC 1872-00` vira `AMC_1872-00`); sem nível, a linha vai para `nivel=__HIVE_DEFAULT_PARTITION__`.
- `periodicidade` como em `valores`.
- Chave natural: (`codigo_serie`, `data`, `nome_nivel_territorial`, `codigo_territorio`), sem repetição na amostra.
- O conversor lê o JSON da série (`ValoresSerie`) e grava `data` como `date`: a fonte entrega a meia-noite com o fuso de Brasília (`2020-01-01T00:00:00-03:00`, ou `-02:00` no horário de verão), e o lake guarda a data local escrita, sem deslocar o fuso (o contrato lê `VALDATA` com o formato `ymd_zero`; o fuso não vai para o lake e o bruto o guarda). `valor` é `float64`, nulo onde a série não tem observação.
- Os nomes e os tipos das colunas vêm do contrato de colunas do fetcher (`contratos/<dataset_id>.columns.toml`), que também guarda a chave de cada coluna na fonte. Uma chave nova na fonte faz a conversão do arquivo falhar até o contrato declará-la; um valor fora do tipo declarado também (só uma fração mínima, 0,1%, vira nulo, e a contagem fica no rodapé do Parquet, `quantilica.cast_nulls`).
- Texto vazio em `nome_nivel_territorial` e `codigo_territorio` vira nulo.

## Cuidados de uso

- **Mesma série em mais de uma pasta** (mesma causa de `valores`): 90 códigos aparecem em `regional/` e `series/`, e 2 em `series/` e `social/` (`PNADCT_PERDESUF` e `PNADCT_TXDSCUPUF`). O conversor mantém só a cópia de carimbo mais recente de qualquer pasta. Antes da correção (até a 0.3.2) a última pasta em ordem alfabética substituía as outras mesmo sendo mais antiga: em `ADMISNC`, a cópia de `series/` (448.562 linhas, de 2026-11-04) vencia a de `regional/` (454.175, de 2026-11-05). Se o lake foi gerado por versão anterior, reconverta (veja o `CHANGELOG.md`).
- **Junte por nível e código.** `codigo_territorio` sozinho repete entre níveis; use `nome_nivel_territorial` e `codigo_territorio` com `territorios`.
- **Nome do nível.** `nivel` (partição) e `nome_nivel_territorial` (coluna) diferem: `Municipios` e `Municípios`.
- **Escala e unidade por série.** Consulte `series.nome_unidade` e `series.nome_multiplicador`.
- **Valores muito grandes.** O máximo da amostra é 47,2 bilhões (série de despesa ou crédito); confira a escala antes de agregar níveis.
- **Não some níveis.** Brasil, regiões, estados e municípios convivem no mesmo dataset; somar todos conta o mesmo valor várias vezes.
- **Séries sociais.** `base=social` nunca é usada: as séries sociais estão aqui, não em `valores`.

## Exemplos

Valor de uma série para os estados (nível `Estados`), sem somar com outros níveis:

```python
import duckdb

duckdb.sql("""
    SELECT v.data, t.nome_territorio AS estado, v.valor
    FROM read_parquet('lake/ipeadata/valores_regional/nivel=Estados/**/*.parquet', hive_partitioning = true) v
    JOIN read_parquet('lake/ipeadata/territorios/*.parquet') t
      ON t.nome_nivel_territorial = 'Estados' AND t.codigo_territorio = v.codigo_territorio
    WHERE v.codigo_serie = 'DFCOME'
    ORDER BY v.data, estado
    LIMIT 20
""").show()
```

## Referências

- API do Ipeadata (entidades Valores e Territórios): http://www.ipeadata.gov.br/api/
- Direitos de uso: http://www.ipeadata.gov.br/iframe_direitouso.aspx
