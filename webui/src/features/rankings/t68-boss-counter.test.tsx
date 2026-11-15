import { expect, it } from 'vitest'
import { screen, waitFor } from '@testing-library/react'
import { renderReadPage } from '../../test/render-read-page'
import { ShortlistPage } from './ShortlistPage'

const old='00000000-0000-0000-0000-000000000001', current='00000000-0000-0000-0000-000000000002'
const stamp='2026-11-08T13:00:00Z'
function mount(path: string) {
 const calls: URL[]=[]
 renderReadPage(path,<ShortlistPage/>,url=>{
  calls.push(url)
  if(url.pathname.endsWith('/semesters')) return {data:[{season:'FALL-2026',seasonType:'FALL',seasonYear:2026,domains:['rankings']}]}
  if(url.pathname.endsWith('/runs')) return {data:[{runId:current,asOf:stamp,isFinal:false,isCurrent:true},{runId:old,asOf:stamp,isFinal:false,isCurrent:false}]}
  if(url.pathname.endsWith('/rankings')||url.pathname.endsWith('/shortlist-candidates')) return {data:[],meta:{runId:url.searchParams.get('run'),asOf:stamp,publishedAt:stamp,isFinal:false,stale:false},page:{limit:50,offset:0,total:0}}
 })
 return calls
}
it('review: an explicit historical UUID survives omitted season defaulting',async()=>{
 const calls=mount('/rankings/shortlist?run='+old)
 await screen.findByText('No ranked members match these filters.')
 await waitFor(()=>expect(screen.getByLabelText('Location')).toHaveTextContent('season=FALL-2026'))
 expect(screen.getByLabelText('Location')).toHaveTextContent('run='+old)
 expect(calls.filter(x=>x.pathname.endsWith('/shortlist-candidates')).every(x=>x.searchParams.get('run')===old)).toBe(true)
})
it('review: invalid explicit minimum does not silently broaden to zero',async()=>{
 const calls=mount('/rankings/shortlist?season=FALL-2026&run=current&minScore=101')
 expect(await screen.findByRole('alert')).toHaveTextContent('Minimum score must be a finite number from 0 to 100.')
 expect(screen.getByLabelText('Minimum score')).toHaveAttribute('aria-invalid','true')
 expect(screen.getByText(/CSV export is paused until minimum filters are valid/)).toBeInTheDocument()
 const requests=calls.filter(x=>x.pathname.endsWith('/shortlist-candidates'))
 expect(requests.some(x=>x.searchParams.get('minScore')==='0')).toBe(false)
 expect(requests).toHaveLength(0)
})
