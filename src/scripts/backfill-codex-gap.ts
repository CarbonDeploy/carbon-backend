#!/usr/bin/env ts-node

// Fills gaps in Codex price history (e.g. after the Codex key lapsed). The live poller only
// appends new prices and seeding skips tokens that already have history, so gaps never heal.
// Only tokens listed on the exchange are backfilled, from each token's last stored point to now.
//
// Usage: npm run backfill:codex-gap -- [blockchainType=bsc] [--dry-run]

import 'reflect-metadata';
import { DataSource } from 'typeorm';
import * as dotenv from 'dotenv';
import { ConfigService } from '@nestjs/config';
import { BlockchainType, DeploymentService, NATIVE_TOKEN } from '../deployment/deployment.service';
import { CodexService } from '../codex/codex.service';

dotenv.config();

const MIN_GAP_SECONDS = 24 * 60 * 60;

async function main() {
  const args = process.argv.slice(2);
  const dryRun = args.includes('--dry-run');
  const blockchainType = (args.find((a) => !a.startsWith('--')) || BlockchainType.Bsc) as BlockchainType;

  const config = new ConfigService();
  const deploymentService = new DeploymentService(config);
  const codex = new CodexService(config);
  const deployment = deploymentService.getDeploymentByBlockchainType(blockchainType);
  const tokenMap = deploymentService.getLowercaseTokenMap(deployment);

  const dataSource = new DataSource({
    type: 'postgres',
    url: process.env.DATABASE_URL,
    ssl: process.env.DATABASE_SSL_ENABLED === '1' ? { rejectUnauthorized: false } : false,
  });
  await dataSource.initialize();

  try {
    const tokens: { address: string }[] = await dataSource.query(
      `SELECT DISTINCT lower(address) AS address FROM tokens WHERE "blockchainType" = $1`,
      [blockchainType],
    );

    // Mapped tokens are charted from their Ethereum counterpart, so that is the history to fill
    const targets = new Map<string, { chain: BlockchainType; address: string }>();
    for (const { address } of tokens) {
      const target = tokenMap[address]
        ? { chain: BlockchainType.Ethereum, address: tokenMap[address] }
        : { chain: blockchainType, address };
      targets.set(`${target.chain}:${target.address}`, target);
    }

    const now = Math.floor(Date.now() / 1000);
    let inserted = 0;

    for (const { chain, address } of targets.values()) {
      const [{ last }] = await dataSource.query(
        `SELECT extract(epoch FROM max(timestamp))::bigint AS last FROM "historic-quotes"
         WHERE "blockchainType" = $1 AND "tokenAddress" = $2 AND provider = 'codex'`,
        [chain, address],
      );
      // No history at all is the seeding job's case, not a gap
      if (!last || now - Number(last) < MIN_GAP_SECONDS) continue;

      const from = Number(last) + 1;
      const label = `${chain} ${address} from ${new Date(from * 1000).toISOString()}`;
      if (dryRun) {
        console.log(`[dry-run] would backfill ${label}`);
        continue;
      }

      const chainDeployment = deploymentService.getDeploymentByBlockchainType(chain);
      const isNative = address === NATIVE_TOKEN.toLowerCase() && chainDeployment.nativeTokenAlias;
      const fetchAddress = isNative ? chainDeployment.nativeTokenAlias.toLowerCase() : address;
      const quotes = (await codex.getHistoricalQuotes(chainDeployment, [fetchAddress], from, now))[fetchAddress] || [];
      const rows = quotes.filter((q) => q.usd && q.timestamp > Number(last));

      if (rows.length > 0) {
        const values = rows.map((_, i) => `($1, $2, 'codex', $${i * 2 + 3}, to_timestamp($${i * 2 + 4}))`).join(',');
        await dataSource.query(
          `INSERT INTO "historic-quotes" ("blockchainType", "tokenAddress", provider, usd, timestamp) VALUES ${values}`,
          [chain, address, ...rows.flatMap((q) => [`${q.usd}`, q.timestamp])],
        );
        inserted += rows.length;
      }
      console.log(`Backfilled ${rows.length} points for ${label}`);
    }

    console.log(`Done: ${targets.size} tokens checked, ${inserted} points inserted${dryRun ? ' (dry run)' : ''}`);
  } finally {
    await dataSource.destroy();
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
