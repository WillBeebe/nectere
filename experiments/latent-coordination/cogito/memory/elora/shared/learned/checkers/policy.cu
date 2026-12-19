// Binary protocol with selfplay.go. One block per live game, one lane per legal turn.
#include <cuda_fp16.h>
#include <cuda_runtime.h>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

#define CU(call) do { cudaError_t e=(call); if (e!=cudaSuccess) {fprintf(stderr,"%s: %s\n",#call,cudaGetErrorString(e));exit(2);} } while(0)
constexpr int D=12,H=32,W=H*(D+2)+1,N=1000,L=128;
struct Candidate {float x[D],noise;};
struct Choice {uint32_t sampled,greedy;};
__constant__ float wf[W];
__constant__ __half wh[W];
template<typename T> __device__ T madd(T a,T b,T c);
template<> __device__ float madd(float a,float b,float c) {return fmaf(a,b,c);}
template<> __device__ __half madd(__half a,__half b,__half c) {return __hfma(a,b,c);}

template<typename T>
__global__ void score(const uint32_t* offsets,const Candidate* rows,Choice* result) {
    const int game=blockIdx.x,i=threadIdx.x;
    const uint32_t begin=offsets[game], n=offsets[game+1]-begin;
    const T *w;
    if constexpr (sizeof(T)==2) w=wh;
    else w=wf;
    __shared__ float value[L];
    if (i<n) {
        T x[D];
        #pragma unroll
        for (int j=0;j<D;j++) x[j]=T(rows[begin+i].x[j]);
        T y=w[W-1];
        for (int h=0;h<H;h++) {
            const auto a=w+h*(D+2);
            T z=a[D];
            #pragma unroll
            for (int j=0;j<D;j++) z=madd(x[j],a[j],z);
            if(float(z)>0) y=madd(z,a[D+1],y);
        }
        value[i]=float(y);
    }
    __syncthreads();
    if(i==0) {
        Choice c={0,0};
        float best=-1.e20f;
        for(uint32_t j=0;j<n;j++) {
            if(value[j]>value[c.greedy]) c.greedy=j;
            // Exploration uses identical FP32 Gumbel noise in both modes.
            float v=value[j]+rows[begin+j].noise;
            if(v>best) {best=v; c.sampled=j;}
        }
        result[game]=c;
    }
}
template<typename T> void read(T* dst,int n) {if(fread(dst,sizeof(T),n,stdin)!=size_t(n)) exit(3);}
int main() {
    float weights[W];
    __half rounded[W];
    read(weights,W);
    for(int i=0;i<W;i++) rounded[i]=__float2half_rn(weights[i]);
    CU(cudaMemcpyToSymbol(wf,weights,sizeof(weights)));
    CU(cudaMemcpyToSymbol(wh,rounded,sizeof(rounded)));
    static uint32_t offsets[N+1];
    static Candidate rows[N*L];
    static Choice choices[N];
    uint32_t* devOffsets;
    Candidate* devRows;
    Choice* devChoices;
    CU(cudaMalloc(&devOffsets,sizeof(offsets)));
    CU(cudaMalloc(&devRows,sizeof(rows)));
    CU(cudaMalloc(&devChoices,sizeof(choices)));
    cudaEvent_t start,stop;
    CU(cudaEventCreate(&start));
    CU(cudaEventCreate(&stop));
    uint32_t mode,n;
    while(fread(&mode,4,1,stdin)==1) {
        read(&n,1);
        if((mode!=16 && mode!=32) || n==0 || n>N) return 4;
        read(offsets,n+1);
        if(offsets[0]!=0 || offsets[n]>N*L) return 5;
        for(int i=0;i<n;i++) if(offsets[i]>=offsets[i+1]||offsets[i+1]-offsets[i]>L) return 5;
        read(rows,offsets[n]);
        CU(cudaMemcpy(devOffsets,offsets,(n+1)*4,cudaMemcpyHostToDevice));
        CU(cudaMemcpy(devRows,rows,offsets[n]*sizeof(Candidate),cudaMemcpyHostToDevice));
        CU(cudaEventRecord(start));
        if(mode==16) score<__half><<<n,L>>>(devOffsets,devRows,devChoices);
        else score<float><<<n,L>>>(devOffsets,devRows,devChoices);
        CU(cudaEventRecord(stop));
        CU(cudaGetLastError());
        CU(cudaEventSynchronize(stop));
        float ms;
        CU(cudaEventElapsedTime(&ms,start,stop));
        CU(cudaMemcpy(choices,devChoices,n*sizeof(Choice),cudaMemcpyDeviceToHost));
        fwrite(&ms,4,1,stdout);
        fwrite(choices,sizeof(Choice),n,stdout);
        fflush(stdout);
    }
    CU(cudaDeviceReset());
    return 0;
}
