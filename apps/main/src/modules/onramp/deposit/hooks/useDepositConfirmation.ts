import { hub } from "@galacticcouncil/descriptors"
import { formatSourceChainAddress } from "@galacticcouncil/utils"
import { SubstrateQueryConfig } from "@galacticcouncil/xc-core"
import { useMemo } from "react"
import {
  catchError,
  filter,
  map,
  merge,
  mergeMap,
  Observable,
  of,
  take,
  timer,
} from "rxjs"

import { assethub } from "@/api/external/assethub"
import { useCrossChainConfigService } from "@/api/xcm"
import { useObservable } from "@/hooks/useObservable"

export type DepositConfirmationResult = "confirmed" | "timeout" | "skipped"

export type UseDepositConfirmationProps = {
  address: string
  chainKey: string
  assetKey: string
  targetBalance: bigint | null
  onSettled: (result: DepositConfirmationResult) => void
}

type WatchableStorage = {
  watchValue: (...args: Array<unknown>) => Observable<{ value: unknown }>
}

type StorageApi = Record<
  string,
  Record<string, WatchableStorage | undefined> | undefined
>

const CONFIRMATION_TIMEOUT_MS = 60_000

export const useDepositConfirmation = ({
  address,
  chainKey,
  assetKey,
  targetBalance,
  onSettled,
}: UseDepositConfirmationProps) => {
  const configService = useCrossChainConfigService()

  const result$ = useMemo(() => {
    const skip = of<DepositConfirmationResult>("skipped")

    // Only Asset Hub is supported for deposits
    const isAssethub = chainKey === assethub.key
    if (!address || targetBalance === null || !isAssethub) {
      return skip
    }

    const route = configService
      .getChainRoutes(assethub)
      .getUniqueRoutes()
      .find(({ source }) => source.asset.key === assetKey)

    if (!route) return skip

    const config = route.source.balance.build({
      address: formatSourceChainAddress(address, assethub),
      asset: route.source.asset,
      chain: assethub,
    })

    if (!(config instanceof SubstrateQueryConfig)) return skip

    const { module, func, args, transform } = config

    const query = assethub.client.getTypedApi(hub)
      .query as unknown as StorageApi
    const storageEntry = query[module]?.[func]

    if (!storageEntry) return skip

    const confirmed$ = storageEntry
      .watchValue(...args, { at: "finalized" })
      .pipe(
        mergeMap(({ value }) => transform(value)),
        filter((balance) => balance >= targetBalance),
        map((): DepositConfirmationResult => "confirmed"),
      )

    const timeout$ = timer(CONFIRMATION_TIMEOUT_MS).pipe(
      map((): DepositConfirmationResult => "timeout"),
    )

    return merge(confirmed$, timeout$).pipe(
      take(1),
      catchError(() => {
        return of<DepositConfirmationResult>("skipped")
      }),
    )
  }, [address, assetKey, chainKey, configService, targetBalance])

  useObservable(result$, { enabled: true, onUpdate: onSettled })
}
