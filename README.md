# ipeadata-fetcher

[![CI](https://github.com/Quantilica/ipeadata-fetcher/actions/workflows/test.yml/badge.svg)](https://github.com/Quantilica/ipeadata-fetcher/actions/workflows/test.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)

Coletor e conversor Lake Hive para dados abertos de **Instituto de Pesquisa Econômica Aplicada (Ipeadata)** (`ipeadata`), parte do ecossistema [Quantilica](https://quantilica.com).

## Instalação

### Via CLI Quantilica (recomendado)

```bash
quantilica install ipeadata
```

Para instalar com suporte à conversão Parquet Lake:

```bash
quantilica install ipeadata --extra analysis
```

### Como biblioteca Python

```bash
uv add ipeadata-fetcher --index https://index.quantilica.com/simple/
```

Com o extra de análise analítica:

```bash
uv add 'ipeadata-fetcher[analysis]' --index https://index.quantilica.com/simple/
```

## Uso via CLI

```bash
# Listar conjuntos disponíveis
quantilica ipeadata list

# Verificar novos arquivos e frescor
quantilica ipeadata check

# Sincronizar arquivos para o diretório local bruto
quantilica ipeadata sync -o /data/ipeadata

# Converter acervo bruto para o Universal Hive Parquet Lake
quantilica ipeadata convert -i /data/ipeadata --lake /data/lake
```

## Documentação dos dados

O que cada dataset contém, de onde vem, como chega ao lake e os cuidados de uso: [docs/README.md](docs/README.md).

### Parquet tipado e contrato de colunas

O Parquet do lake é **tipado** e tem nomes descritivos em português (`SERCODIGO` → `codigo_serie`, `VALDATA` → `data`, `VALVALOR` → `valor`, `NIVNOME` → `nome_nivel_territorial`, `TERCODIGO` → `codigo_territorio`). `data` é `date` (a fonte entrega a meia-noite com o fuso de Brasília; o contrato lê o texto direto com o formato `ymd_zero` e o lake guarda a data local escrita), `valor` é `float64` (as séries trazem de nenhuma a muitas casas decimais), `SERATUALIZACAO` vira instante em UTC, os indicadores viram lógicos e os códigos (série, tema, território, país) continuam texto. Nos valores, `base` ou `nivel`, `periodicidade` e `ano` não ficam dentro do Parquet: o leitor os obtém do nome do diretório.

Cada dataset tem um **contrato de colunas**, um arquivo `contratos/<dataset_id>.columns.toml` empacotado com o fetcher. Ele é a fonte única de nomes e tipos: diz o nome da coluna no lake, a chave na fonte, o tipo, o formato, a descrição e a unidade que alimentam a documentação. O conversor o lê por `ipeadata_fetcher.lake.contrato(dataset_id)` e o aplica na escrita; o rodapé do Parquet registra `quantilica.schema_version` e o contrato (nos arquivos agrupados por ano, em cada série membro).

- Uma chave do JSON que o contrato não declara **faz a conversão falhar**, com o nome da coluna na mensagem: declare-a no contrato (e suba `contract_version`) antes de reconverter.
- Um valor que não converte derruba a série (ou a dimensão) quando passa de 0,1% das linhas; abaixo disso vira nulo e é contado no rodapé (`quantilica.cast_nulls`).
- Mudar o contrato (versão ou conteúdo) faz o próximo `convert` reconverter os arquivos, sem `--force`.

## Licença

Distribuído sob licença MIT. Consulte [LICENSE](LICENSE) para mais detalhes.
